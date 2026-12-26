import { Handle, Position, ReactFlow, ReactFlowProvider, type Node, type NodeProps, type NodeTypes } from '@xyflow/react'
import { Inbox, Workflow } from 'lucide-react'
import { memo, useMemo } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { buildEnvGraph, imageName, type EnvFlowNode, type EnvNodeData, type PipelineBoxData } from '../../lib/graph'
import { phaseOf } from '../../lib/phase'
import { useGraph } from '../../lib/queries'
import { EmptyState } from '../common/EmptyState'
import { ErrorState } from '../common/ErrorState'
import { Loading } from '../common/Loading'
import { cn } from '../ui/cn'

const seg = encodeURIComponent

function pipelinePath(project: string, env: string, pipeline: string) {
  return `/projects/${seg(project)}/${seg(env)}/pipelines/${seg(pipeline)}`
}

// The dot of a node's phase; idle (no run has reached it) is quiet.
function phaseDot(phase: string): string {
  switch (phaseOf(phase)) {
    case 'running':
      return 'bg-sky-500 animate-pulse'
    case 'succeeded':
      return 'bg-emerald-500'
    case 'failed':
      return 'bg-destructive'
    case 'cancelled':
      return 'bg-amber-500'
    case 'pending':
      return 'bg-sky-300'
    default:
      return 'bg-muted-foreground/40'
  }
}

// The handles only anchor edges; they are not drawn.
const hiddenHandle = '!pointer-events-none !h-1 !w-1 !min-w-0 !border-0 !bg-transparent'

const PipelineBox = memo(function PipelineBox({ data }: NodeProps<Node<PipelineBoxData, 'pipeline'>>) {
  return (
    <div className="h-full w-full cursor-pointer rounded-xl border border-dashed border-foreground/20 bg-muted/30">
      <div className="flex items-center gap-1.5 px-3 pt-1.5 text-[11px]">
        <Workflow aria-hidden className="h-3 w-3 text-muted-foreground" />
        <span className="truncate font-semibold">{data.pipeline}</span>
        <span className="text-muted-foreground">{`${data.nodes} ${data.nodes === 1 ? 'node' : 'nodes'}`}</span>
      </div>
    </div>
  )
})

const EnvNodeChip = memo(function EnvNodeChip({ data }: NodeProps<Node<EnvNodeData, 'envNode'>>) {
  const n = data.node
  const what = n.rill ?? (n.image ? imageName(n.image) : '')
  return (
    <div className="flex h-full w-full cursor-pointer items-center gap-2 rounded-lg border bg-card px-2.5 shadow-sm" title={`${n.label}: ${n.phase}`}>
      <Handle type="target" position={Position.Left} isConnectable={false} className={hiddenHandle} />
      <span aria-hidden className={cn('h-2 w-2 shrink-0 rounded-full', phaseDot(n.phase))} />
      <span className="min-w-0">
        <span className="block truncate font-mono text-[11px] font-medium">{n.label}</span>
        {what && <span className="block truncate text-[10px] text-muted-foreground">{what}</span>}
      </span>
      <Handle type="source" position={Position.Right} isConnectable={false} className={hiddenHandle} />
    </div>
  )
})

const QueueChip = memo(function QueueChip({ data }: NodeProps<Node<EnvNodeData, 'queue'>>) {
  const q = data.node
  return (
    <div className="flex h-full w-full cursor-pointer items-center gap-2 rounded-full border bg-card px-3 shadow-sm" title={`Queue ${q.label}`}>
      <Inbox aria-hidden className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
      <span className="min-w-0">
        <span className="block truncate text-[11px] font-medium">{q.label}</span>
        <span className="block truncate text-[10px] text-muted-foreground">{q.pipeline ? `runs ${q.pipeline}` : 'queue'}</span>
      </span>
      <span aria-hidden className={cn('ml-auto h-2 w-2 shrink-0 rounded-full', phaseDot(q.phase))} />
      <Handle type="source" position={Position.Right} isConnectable={false} className={hiddenHandle} />
    </div>
  )
})

const nodeTypes: NodeTypes = { pipeline: PipelineBox, envNode: EnvNodeChip, queue: QueueChip }

// pipelineOf is the pipeline a click on n opens: its own, or the one a
// queue runs.
function pipelineOf(n: EnvFlowNode): string {
  return n.type === 'pipeline' ? n.data.pipeline : n.data.node.pipeline
}

// EnvGraph is a small map of an environment: its pipelines, each a box of
// its nodes, and its queues with an edge to the pipeline they feed; each
// node's dot is its phase in the newest run. A click opens the pipeline;
// the map itself does not pan, zoom or select.
export function EnvGraph({ project, env }: { project: string; env: string }) {
  const q = useGraph(project)
  const navigate = useNavigate()
  const graphEnv = q.data?.environments.find((e) => e.name === env)
  const graph = useMemo(() => (graphEnv ? buildEnvGraph(graphEnv) : undefined), [graphEnv])

  if (q.isPending) return <Loading label="Loading graph…" className="py-8" />
  if (q.isError) return <ErrorState title="The environment graph cannot be read" error={q.error} onRetry={() => void q.refetch()} />
  if (!graph || graph.nodes.length === 0) {
    return <EmptyState icon={Workflow} title="Nothing to draw yet" body={`Pipelines and queues of ${env} show here.`} className="py-8" />
  }

  const pipelines = graph.nodes.filter((n) => n.type === 'pipeline')
  return (
    <div className="space-y-2">
      <div aria-label={`Graph of ${env}`} role="group" className="h-72 overflow-hidden rounded-lg border bg-background">
        <ReactFlowProvider>
          <ReactFlow
            nodes={graph.nodes as Node[]}
            edges={graph.edges}
            nodeTypes={nodeTypes}
            onNodeClick={(_, n) => {
              const p = pipelineOf(n as EnvFlowNode)
              if (p) navigate(pipelinePath(project, env, p))
            }}
            nodesDraggable={false}
            nodesConnectable={false}
            elementsSelectable={false}
            edgesFocusable={false}
            nodesFocusable={false}
            panOnDrag={false}
            zoomOnScroll={false}
            zoomOnPinch={false}
            zoomOnDoubleClick={false}
            preventScrolling={false}
            deleteKeyCode={null}
            fitView
            fitViewOptions={{ padding: 0.12, maxZoom: 1 }}
            minZoom={0.1}
            proOptions={{ hideAttribution: true }}
          />
        </ReactFlowProvider>
      </div>
      {/* The same pipelines as links, for the keyboard and screen readers. */}
      <ul aria-label={`Pipelines of ${env}`} className="flex flex-wrap gap-x-3 gap-y-1 text-xs">
        {pipelines.map((n) => (
          <li key={n.id}>
            <Link to={pipelinePath(project, env, pipelineOf(n))} className="text-muted-foreground underline-offset-4 hover:text-foreground hover:underline">
              {pipelineOf(n)}
            </Link>
          </li>
        ))}
      </ul>
    </div>
  )
}
