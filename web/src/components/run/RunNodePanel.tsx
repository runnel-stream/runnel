import { X } from 'lucide-react'
import { useState } from 'react'
import { formatBytes } from '../../lib/format'
import { nodeStatus } from '../../lib/runGraph'
import { nodePorts, nodeVersion, runNode } from '../../lib/runNode'
import type { RunDetail } from '../../lib/types'
import { PhaseBadge } from '../common/PhaseBadge'
import { Button } from '../ui/button'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../ui/tabs'
import { ConfigTab } from './ConfigTab'
import { LogsTab } from './LogsTab'
import { MetricsTab } from './MetricsTab'
import { OutputTab } from './OutputTab'

type Tab = 'output' | 'logs' | 'metrics' | 'config'

interface RunNodePanelProps {
  project: string
  env: string
  record: RunDetail
  nodeId: string
  onClose: () => void
}

// RunNodePanel is the right panel of run mode for the node selected: its
// output, log, metrics and configuration. The tab picked stays as another
// node is selected; until one is picked, a node without output ports
// opens on its log.
export function RunNodePanel({ project, env, record, nodeId, onClose }: RunNodePanelProps) {
  const node = runNode(record, nodeId)
  const hasPorts = nodePorts(node).length > 0
  const held = (node.record?.ports ?? []).reduce((n, p) => n + p.bytes, 0)
  const [picked, setPicked] = useState<Tab | null>(null)
  const tab: Tab = picked ?? (hasPorts ? 'output' : 'logs')
  const phase = nodeStatus(record)[nodeId]?.phase
  const version = nodeVersion(node)

  return (
    <aside aria-label={`Node ${nodeId}`} className="flex h-full flex-col">
      <div className="flex h-11 shrink-0 items-center gap-2 border-b pl-3 pr-1.5">
        <h2 className="min-w-0 truncate font-mono text-sm font-semibold" title={nodeId}>
          {nodeId}
        </h2>
        {version && (
          <span className="min-w-0 truncate font-mono text-xs text-muted-foreground" title={version.title}>
            {version.text}
          </span>
        )}
        {phase && <PhaseBadge phase={phase} />}
        <Button variant="ghost" size="icon" className="ml-auto" aria-label="Close" onClick={onClose}>
          <X />
        </Button>
      </div>
      <Tabs value={tab} onValueChange={(v) => setPicked(v as Tab)} className="flex min-h-0 flex-1 flex-col">
        <TabsList className="h-9 shrink-0 gap-0 px-2">
          <TabsTrigger value="output" className="py-1.5 text-xs">
            Output
            {held > 0 && <span className="ml-1.5 rounded bg-muted px-1 text-[10px] font-normal tabular-nums text-muted-foreground">{formatBytes(held)}</span>}
          </TabsTrigger>
          <TabsTrigger value="logs" className="py-1.5 text-xs">
            Logs
          </TabsTrigger>
          <TabsTrigger value="metrics" className="py-1.5 text-xs">
            Metrics
          </TabsTrigger>
          <TabsTrigger value="config" className="py-1.5 text-xs">
            Config
          </TabsTrigger>
        </TabsList>
        {/* Each tab starts over for another node: its picks are that node's. */}
        <TabsContent value="output" className="min-h-0 flex-1 pt-0">
          <OutputTab key={nodeId} project={project} env={env} record={record} nodeId={nodeId} />
        </TabsContent>
        <TabsContent value="logs" className="min-h-0 flex-1 pt-0">
          <LogsTab key={nodeId} project={project} env={env} record={record} nodeId={nodeId} />
        </TabsContent>
        <TabsContent value="metrics" className="min-h-0 flex-1 pt-0">
          <MetricsTab key={nodeId} project={project} env={env} record={record} nodeId={nodeId} />
        </TabsContent>
        <TabsContent value="config" className="min-h-0 flex-1 pt-0">
          <ConfigTab record={record} nodeId={nodeId} />
        </TabsContent>
      </Tabs>
    </aside>
  )
}
