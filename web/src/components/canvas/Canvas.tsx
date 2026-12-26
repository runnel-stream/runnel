import {
  Background,
  BackgroundVariant,
  Controls,
  MiniMap,
  ReactFlow,
  ReactFlowProvider,
  type Connection,
  type Edge,
  type NodeChange,
  type NodeTypes,
  type XYPosition,
} from '@xyflow/react'
import { useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import { DEFAULT_PORT, INPUT_PORT, nodeSize, type GraphEdge, type StepNodeData } from '../../lib/graph'
import type { Edge as PipelineEdge } from '../../lib/types'
import { categoryColor, StepNode, type StepFlowNode, type StepStatus } from './StepNode'

// CanvasNode is a step card to draw; run mode adds its status, edit mode
// the operator's complaint about the node (problem).
export type CanvasNode = StepNodeData & { status?: StepStatus; problem?: string }

// A connection as the pipeline stores it: from a node's output port to
// another node's input.
export type CanvasConnection = Pick<PipelineEdge, 'from' | 'port' | 'to'>

export interface CanvasProps {
  nodes: CanvasNode[]
  edges: GraphEdge[]
  // Called with a node's id when it is clicked, and null when the empty
  // canvas is.
  onSelect?: (id: string | null) => void
  selectedId?: string | null
  // Nodes cannot be dragged.
  readOnly?: boolean
  // Edit mode: cards are dragged, ports connected, edges selected, and
  // the selected node or edge deleted with Delete or Backspace.
  editable?: boolean
  // A drag has ended: where the dragged cards now are.
  onMove?: (positions: Record<string, XYPosition>) => void
  onConnect?: (edge: CanvasConnection) => void
  onDeleteNodes?: (ids: string[]) => void
  onDeleteEdges?: (edges: GraphEdge[]) => void
  // Whether a connection being drawn may be made.
  isValidConnection?: (edge: CanvasConnection) => boolean
  // Drawn over the canvas (panels, overlays inside the flow).
  children?: ReactNode
}

const nodeTypes: NodeTypes = { step: StepNode }

// What inside the canvas still has keys of its own: controls, links,
// fields, menus and lists.
const ownKeys = 'button, a, input, textarea, select, [contenteditable], [role="listbox"], [role="menu"], [role="option"], [role="menuitem"]'

// canvasKeyTarget reports whether a key event is the canvas's: it goes to
// the page itself (nothing focused) or to the canvas, not to one of its
// controls. Delete and Backspace act only then.
export function canvasKeyTarget(target: EventTarget | null): boolean {
  if (target === document.body) return true
  if (!(target instanceof Element)) return false
  return target.closest('.react-flow') !== null && target.closest(ownKeys) === null
}

// undoKeyTarget reports whether Cmd/Ctrl+Z may undo the canvas: where
// canvasKeyTarget says so, and from a button outside dialogs, menus and
// lists; never from a text field or an editor, which undo their own text.
export function undoKeyTarget(target: EventTarget | null): boolean {
  if (canvasKeyTarget(target)) return true
  if (!(target instanceof Element)) return false
  const button = target.closest('button')
  return button !== null && button.closest('[role="dialog"], [role="alertdialog"], [role="menu"], [role="listbox"]') === null
}

function toFlowNode(n: CanvasNode, selectedId: string | null | undefined, readOnly: boolean, editable: boolean): StepFlowNode {
  const size = nodeSize(n)
  return {
    id: n.id,
    type: 'step',
    position: n.position,
    data: n as StepFlowNode['data'],
    width: size.width,
    height: size.height,
    selected: n.id === selectedId,
    draggable: !readOnly,
    connectable: editable,
  }
}

// A label longer than this (bytes and a rate, "986 KB · 35 KB/s"; bytes
// alone are at most 7 characters) is wider than a short edge, whose ends
// the port handles cover: it is raised above the line by about its own
// height, still centred on the edge, its background behind it.
const raiseLabelOver = 8
const raised = { transform: 'translateY(-16px)' }

function toFlowEdge(e: GraphEdge, selected: boolean, editable: boolean): Edge {
  const raise = (e.label?.length ?? 0) > raiseLabelOver
  return {
    id: e.id,
    source: e.from,
    sourceHandle: e.port,
    target: e.to,
    targetHandle: INPUT_PORT,
    animated: e.animated,
    label: e.label,
    ...(raise && { labelStyle: raised, labelBgStyle: raised }),
    focusable: false,
    selectable: editable,
    selected,
  }
}

function connectionOf(c: Connection | Edge): CanvasConnection {
  return { from: c.source, port: c.sourceHandle || DEFAULT_PORT, to: c.target }
}

// Canvas draws step cards and their edges with React Flow: a dotted
// background, zoom controls and a minimap, fitted to the graph when it is
// first drawn. Outside edit mode a drag moves a card on screen only;
// nothing is saved.
export function Canvas(props: CanvasProps) {
  return (
    <ReactFlowProvider>
      <Flow {...props} />
    </ReactFlowProvider>
  )
}

function Flow(props: CanvasProps) {
  const { nodes, edges, onSelect, selectedId, readOnly = false, editable = false, children } = props
  // Where cards are being dragged to, kept until the given nodes change.
  const [moved, setMoved] = useState<Record<string, XYPosition>>({})
  const [movedFor, setMovedFor] = useState(nodes)
  const [selectedEdge, setSelectedEdge] = useState<string | null>(null)
  if (movedFor !== nodes) {
    setMovedFor(nodes)
    setMoved({})
  }
  const flowNodes = useMemo(
    () => nodes.map((n) => toFlowNode(moved[n.id] ? { ...n, position: moved[n.id] } : n, selectedId, readOnly, editable)),
    [nodes, moved, selectedId, readOnly, editable],
  )
  const flowEdges = useMemo(() => edges.map((e) => toFlowEdge(e, e.id === selectedEdge, editable)), [edges, selectedEdge, editable])

  // The latest props and selection, for the key handler.
  const live = useRef({ props, selectedEdge })
  live.current = { props, selectedEdge }

  useEffect(() => {
    if (!editable) return
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== 'Delete' && e.key !== 'Backspace') return
      if (e.metaKey || e.ctrlKey || e.altKey || !canvasKeyTarget(e.target)) return
      const { props: p, selectedEdge: edgeId } = live.current
      const edge = edgeId ? p.edges.find((x) => x.id === edgeId) : undefined
      if (edge) {
        e.preventDefault()
        setSelectedEdge(null)
        p.onDeleteEdges?.([edge])
      } else if (p.selectedId && p.nodes.some((n) => n.id === p.selectedId)) {
        e.preventDefault()
        p.onDeleteNodes?.([p.selectedId])
      }
    }
    document.addEventListener('keydown', onKey)
    return () => document.removeEventListener('keydown', onKey)
  }, [editable])

  const onNodesChange = (changes: NodeChange[]) => {
    // A card React Flow selects (Enter or Space on a focused card) is
    // selected as by a click, so a keyboard user opens its panel and can
    // delete it.
    let picked: string | undefined
    for (const c of changes) if (c.type === 'select' && c.selected) picked = c.id
    if (picked !== undefined && picked !== selectedId) {
      setSelectedEdge(null)
      onSelect?.(picked)
    }
    if (readOnly) return
    const dragging: Record<string, XYPosition> = {}
    const ended: Record<string, XYPosition> = {}
    for (const c of changes) {
      if (c.type !== 'position' || !c.position) continue
      if (c.dragging === false) ended[c.id] = c.position
      else dragging[c.id] = c.position
    }
    if (Object.keys(dragging).length > 0 || Object.keys(ended).length > 0) setMoved((m) => ({ ...m, ...dragging, ...ended }))
    // A drag's end is committed in edit mode; until the new nodes arrive
    // the card stays where it was dropped.
    if (editable && Object.keys(ended).length > 0) props.onMove?.(ended)
  }

  return (
    <ReactFlow
      nodes={flowNodes}
      edges={flowEdges}
      nodeTypes={nodeTypes}
      onNodesChange={onNodesChange}
      onNodeClick={(_, n) => {
        setSelectedEdge(null)
        onSelect?.(n.id)
      }}
      onEdgeClick={
        editable
          ? (_, e) => {
              setSelectedEdge(e.id)
              onSelect?.(null)
            }
          : undefined
      }
      onPaneClick={() => {
        setSelectedEdge(null)
        onSelect?.(null)
      }}
      onConnect={editable ? (c) => props.onConnect?.(connectionOf(c)) : undefined}
      isValidConnection={editable && props.isValidConnection ? (c) => props.isValidConnection!(connectionOf(c)) : undefined}
      nodesDraggable={!readOnly}
      nodesConnectable={editable}
      elementsSelectable
      edgesFocusable={false}
      deleteKeyCode={null}
      fitView
      fitViewOptions={{ padding: 0.2, maxZoom: 1.25 }}
      minZoom={0.2}
      proOptions={{ hideAttribution: true }}
      className="runnel-flow"
    >
      <Background variant={BackgroundVariant.Dots} gap={18} size={1.2} />
      <Controls showInteractive={false} position="bottom-left" />
      <MiniMap
        pannable
        zoomable
        position="bottom-right"
        nodeBorderRadius={6}
        nodeColor={(n) => categoryColor((n as StepFlowNode).data.category)}
        ariaLabel="Overview of the pipeline"
      />
      {children}
    </ReactFlow>
  )
}
