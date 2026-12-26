import { X } from 'lucide-react'
import { useEffect, useId, useState, type KeyboardEvent } from 'react'
import type { HistoryMode } from '../../lib/editor'
import { DEFAULT_PORT, imageName } from '../../lib/graph'
import { renameNode, type Doc } from '../../lib/pipelineDoc'
import { parseRillRef, useRillsOf } from '../../lib/queries'
import type { Descriptor, Output, PipelineNode } from '../../lib/types'
import { categoryColor } from '../canvas/StepNode'
import { Button } from '../ui/button'
import { Input } from '../ui/input'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../ui/tabs'
import { ConfigTab } from './ConfigTab'
import { EnvironmentTab } from './EnvironmentTab'
import type { RillState } from './panelFields'
import { PortsTab } from './PortsTab'
import { RuntimeTab } from './RuntimeTab'

export type PanelChange = (next: Doc, o?: { history?: HistoryMode }) => void

export interface ConfigPanelProps {
  // The project and environment the pipeline is in: the Secrets a node
  // may read are the environment's.
  project: string
  env: string
  doc: Doc
  nodeId: string
  onChange: PanelChange
  // Called after a rename has been written through onChange, with the
  // node's new id.
  onRename: (to: string) => void
  onClose: () => void
}

type Tab = 'config' | 'ports' | 'runtime' | 'environment'

// rillState reads what a rill reference's query knows.
function rillState(node: PipelineNode | undefined, q: { data?: { descriptor: Descriptor }; isError: boolean } | undefined): RillState {
  if (!node?.rill) return { kind: 'image' }
  // A reference that is not <name>@<version> names nothing installed.
  if (!parseRillRef(node.rill)) return { kind: 'missing' }
  if (q?.data) return { kind: 'rill', descriptor: q.data.descriptor }
  if (!q || q.isError) return { kind: 'missing' }
  return { kind: 'loading' }
}

// outputMedia is the media type of an output port: the node's own
// declaration (own), else its descriptor's; undefined when neither says.
function outputMedia(own: Output[] | undefined, fromDescriptor: Output[] | undefined, port: string): string | undefined {
  const find = (list: Output[] | undefined) => {
    for (const o of list ?? []) {
      if (typeof o === 'string') {
        if (o === port) return ''
      } else if (o && o.name === port) return o.mediaType ?? ''
    }
    return undefined
  }
  return find(own) || find(fromDescriptor) || undefined
}

// ConfigPanel is the right panel of edit mode for the node selected: its
// name, and tabs for its config, ports, runtime and environment. Every
// edit goes to onChange as the next document.
export function ConfigPanel({ project, env, doc, nodeId, onChange, onRename, onClose }: ConfigPanelProps) {
  const nodes = doc.spec.nodes ?? []
  const node = nodes.find((n) => n.id === nodeId)
  const incoming = (doc.spec.edges ?? []).find((e) => e.to === nodeId)
  const upstream = incoming ? nodes.find((n) => n.id === incoming.from) : undefined
  const reads = useRillsOf([node?.rill, upstream?.rill].filter((r): r is string => !!r))
  const queryOf = (ref: string | undefined) => (ref ? reads.find((r) => r.ref === ref)?.query : undefined)
  const state = rillState(node, queryOf(node?.rill))
  const [tab, setTab] = useState<Tab>('config')

  if (!node) return null

  const descriptor = state.kind === 'rill' ? state.descriptor : undefined
  let incomingMedia: string | undefined
  if (incoming && upstream) {
    const upDescriptor = queryOf(upstream.rill)?.data?.descriptor
    incomingMedia = outputMedia(upstream.outputs, upDescriptor?.outputs, incoming.port || DEFAULT_PORT)
  }
  const subtitle = node.rill ? (descriptor?.title ?? node.rill) : imageName(node.image ?? '')
  const category = descriptor?.category ?? (node.rill ? '' : 'image')

  return (
    <aside aria-label={`Node ${nodeId}`} className="flex h-full flex-col">
      <div className="flex shrink-0 items-start gap-2 border-b py-2 pl-3 pr-1.5">
        <span aria-hidden className="mt-3 h-2.5 w-2.5 shrink-0 rounded-full" style={{ background: categoryColor(category) }} />
        <div className="min-w-0 flex-1">
          <NodeName doc={doc} nodeId={nodeId} onChange={onChange} onRename={onRename} />
          <p className="mt-1 truncate px-1 text-[11px] text-muted-foreground" title={subtitle}>
            {subtitle}
          </p>
        </div>
        <Button variant="ghost" size="icon" className="mt-0.5" aria-label="Close" onClick={onClose}>
          <X />
        </Button>
      </div>
      <Tabs value={tab} onValueChange={(v) => setTab(v as Tab)} className="flex min-h-0 flex-1 flex-col">
        <TabsList className="h-9 shrink-0 gap-0 px-2">
          <TabsTrigger value="config" className="py-1.5 text-xs">
            Config
          </TabsTrigger>
          <TabsTrigger value="ports" className="py-1.5 text-xs">
            Ports
          </TabsTrigger>
          <TabsTrigger value="runtime" className="py-1.5 text-xs">
            Runtime
          </TabsTrigger>
          <TabsTrigger value="environment" className="py-1.5 text-xs">
            Environment
          </TabsTrigger>
        </TabsList>
        {/* Each tab starts over for another node: what it holds is that node's. */}
        <TabsContent value="config" className="min-h-0 flex-1 overflow-y-auto p-3">
          <ConfigTab key={nodeId} doc={doc} node={node} state={state} onChange={onChange} />
        </TabsContent>
        <TabsContent value="ports" className="min-h-0 flex-1 overflow-y-auto p-3">
          <PortsTab key={nodeId} doc={doc} node={node} state={state} onChange={onChange} />
        </TabsContent>
        <TabsContent value="runtime" className="min-h-0 flex-1 overflow-y-auto p-3">
          <RuntimeTab key={nodeId} doc={doc} node={node} state={state} incomingMedia={incomingMedia} onChange={onChange} />
        </TabsContent>
        <TabsContent value="environment" className="min-h-0 flex-1 overflow-y-auto p-3">
          <EnvironmentTab key={nodeId} project={project} env={env} doc={doc} node={node} state={state} onChange={onChange} />
        </TabsContent>
      </Tabs>
    </aside>
  )
}

interface NodeNameProps {
  doc: Doc
  nodeId: string
  onChange: PanelChange
  onRename: (to: string) => void
}

// NodeName is the node's id, editable: a new id is committed on Enter or
// when the field loses focus; Escape puts the id back. A name renameNode
// refuses is shown under the field and changes nothing.
function NodeName({ doc, nodeId, onChange, onRename }: NodeNameProps) {
  const [text, setText] = useState(nodeId)
  const [error, setError] = useState('')
  const errorId = useId()
  useEffect(() => {
    setText(nodeId)
    setError('')
  }, [nodeId])

  const commit = () => {
    if (text === nodeId) {
      setError('')
      return
    }
    const next = renameNode(doc, nodeId, text)
    if ('error' in next) {
      setError(next.error)
      return
    }
    setError('')
    onChange(next)
    onRename(text)
  }

  const onKeyDown = (e: KeyboardEvent<HTMLInputElement>) => {
    if (e.key === 'Enter') {
      e.preventDefault()
      commit()
    } else if (e.key === 'Escape') {
      setText(nodeId)
      setError('')
    }
  }

  return (
    <div>
      <Input
        aria-label="Node name"
        aria-invalid={error ? true : undefined}
        aria-describedby={error ? errorId : undefined}
        className="h-8 border-transparent bg-transparent px-1 font-mono text-sm font-semibold shadow-none hover:border-input focus-visible:border-input"
        spellCheck={false}
        autoComplete="off"
        value={text}
        onChange={(e) => {
          setText(e.target.value)
          if (error) setError('')
        }}
        onBlur={commit}
        onKeyDown={onKeyDown}
      />
      {error && (
        <p id={errorId} className="mt-1 px-1 text-[11px] text-destructive">
          {error}
        </p>
      )}
    </div>
  )
}
