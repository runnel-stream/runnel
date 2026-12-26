import { useQueryClient } from '@tanstack/react-query'
import { GitBranch, SearchX } from 'lucide-react'
import { useEffect, useMemo, useState, type ReactNode } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { Canvas, type CanvasNode } from '../components/canvas/Canvas'
import { CanvasFrame, CanvasTopBar } from '../components/canvas/CanvasFrame'
import { EmptyState } from '../components/common/EmptyState'
import { ErrorState } from '../components/common/ErrorState'
import { Loading } from '../components/common/Loading'
import { BottomPanel } from '../components/run/BottomPanel'
import { RunHeader } from '../components/run/RunHeader'
import { RunNodePanel } from '../components/run/RunNodePanel'
import { Button } from '../components/ui/button'
import { ApiError } from '../lib/api'
import { buildGraph, parseLayout } from '../lib/graph'
import { isLive } from '../lib/phase'
import { keys, parseRillRef, usePipeline, useRillsOf, useRun } from '../lib/queries'
import { nodeStatus, runEdges } from '../lib/runGraph'
import { useFlow } from '../lib/useFlow'
import type { Descriptor, RunDetail } from '../lib/types'

const seg = encodeURIComponent

function runPath(project: string, env: string, pipeline: string, uid: string) {
  return `/projects/${seg(project)}/${seg(env)}/pipelines/${seg(pipeline)}/runs/${seg(uid)}`
}

// followed reports whether a run is read again while shown: its Run
// exists and has not ended. A run from history only is static.
function followed(d: RunDetail): boolean {
  return d.live && isLive(d.phase)
}

interface RunCanvasProps {
  project: string
  env: string
  pipeline: string
  // The run's UID or name.
  run: string
}

// RunCanvas is the canvas in run mode: a run drawn from its recorded
// spec with each node's status, under the run's header, with its runs,
// timeline and logs below. A run named by its name gets its UID in the
// URL.
export function RunCanvas({ project, env, pipeline, run }: RunCanvasProps) {
  const client = useQueryClient()
  // Whether to follow the run is known from the answer before this one.
  const known = client.getQueryData<RunDetail>(keys.run(project, env, run))
  const q = useRun(project, env, run, { live: known ? followed(known) : true })
  const navigate = useNavigate()

  const data = q.data
  useEffect(() => {
    if (!data || (data.uid === run && data.pipeline === pipeline)) return
    client.setQueryData(keys.run(project, env, data.uid), data)
    navigate(runPath(project, env, data.pipeline, data.uid), { replace: true })
  }, [data, run, pipeline, project, env, client, navigate])

  const topBar = <CanvasTopBar project={project} env={env} pipeline={data?.pipeline ?? pipeline} back="runs" detail={data?.name ?? run} />
  if (q.isPending) {
    return (
      <CanvasFrame header={topBar}>
        <Loading label="Loading run…" className="h-full" />
      </CanvasFrame>
    )
  }
  if (q.isError) {
    const gone = q.error instanceof ApiError && q.error.status === 404
    return (
      <CanvasFrame header={topBar}>
        {gone ? (
          <EmptyState
            icon={SearchX}
            title="Run not found"
            body={`There is no run ${run} in ${env}.`}
            action={
              <Button asChild variant="outline" size="sm">
                <Link to={`/projects/${seg(project)}/${seg(env)}?tab=runs`}>Back to runs</Link>
              </Button>
            }
            className="m-8"
          />
        ) : (
          <ErrorState title="This run cannot be read" error={q.error} onRetry={() => void q.refetch()} className="m-8" />
        )}
      </CanvasFrame>
    )
  }
  return <RunView project={project} env={env} topBar={topBar} record={q.data} />
}

interface RunViewProps {
  project: string
  env: string
  topBar: ReactNode
  record: RunDetail
}

function RunView({ project, env, topBar, record }: RunViewProps) {
  // The current pipeline gives only its layout, and tells whether it still
  // exists; any error reading it leaves the run drawn without them.
  const p = usePipeline(project, env, record.pipeline)
  const spec = record.pipelineSpec
  const specNodes = spec?.nodes ?? []
  const rills = useRillsOf(specNodes.flatMap((n) => (n.rill ? [n.rill] : [])))
  const [selected, setSelected] = useState<string | null>(null)

  const waiting = p.isPending || rills.some(({ ref, query }) => parseRillRef(ref) !== null && query.isPending)
  const descriptors: Record<string, Descriptor | undefined> = {}
  for (const { ref, query } of rills) descriptors[ref] = query.data?.descriptor
  const descriptorsKey = rills.map(({ ref, query }) => `${ref}:${query.dataUpdatedAt}:${query.status}`).join('|')
  const annotations = p.data?.object.metadata.annotations
  const graph = useMemo(
    () => (spec ? buildGraph(spec, descriptors, parseLayout(annotations)) : { nodes: [], edges: [] }),
    // descriptorsKey stands for descriptors, which is rebuilt on every
    // render.
    [spec, annotations, descriptorsKey],
  )
  // The flow's record carries the live counters over the record read.
  const flow = useFlow(project, env, record)
  const shown = flow.record
  const status = useMemo(() => nodeStatus(shown), [shown])
  const nodes = useMemo<CanvasNode[]>(() => {
    const live = followed(record)
    return graph.nodes.map((n) => {
      const s = status[n.id]
      if (!live || !s) return { ...n, status: s }
      const lagBytes = shown.nodes?.find((x) => x.id === n.id)?.lagBytes
      return { ...n, status: { ...s, moving: flow.nodeMoving(n.id), lagBytes } }
    })
  }, [graph, status, record, shown, flow])
  const edges = useMemo(() => runEdges(graph.edges, shown, status, flow), [graph, shown, status, flow])

  const header = (
    <>
      {topBar}
      <RunHeader project={project} env={env} record={record} status={status} pipelineExists={!!p.data} />
    </>
  )

  let content: ReactNode
  if (specNodes.length === 0) {
    content = <EmptyState icon={GitBranch} title="This run’s record holds no pipeline" body="Its nodes are listed in the timeline below." className="m-8" />
  } else if (waiting) {
    content = <Loading label="Loading rills…" className="h-full" />
  } else {
    content = <Canvas nodes={nodes} edges={edges} onSelect={setSelected} selectedId={selected} readOnly />
  }

  const selectedStatus = selected ? status[selected] : undefined
  return (
    <CanvasFrame
      header={header}
      right={
        selected && selectedStatus ? (
          <RunNodePanel project={project} env={env} record={shown} nodeId={selected} onClose={() => setSelected(null)} />
        ) : undefined
      }
      bottom={<BottomPanel project={project} env={env} record={shown} selectedNode={selected} />}
    >
      {content}
    </CanvasFrame>
  )
}
