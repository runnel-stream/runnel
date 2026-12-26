import { GitBranch, Plus, SearchX } from 'lucide-react'
import { useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import { Link, Navigate, useNavigate, useParams, useSearchParams } from 'react-router-dom'
import { Canvas, undoKeyTarget, type CanvasConnection, type CanvasNode } from '../components/canvas/Canvas'
import { CanvasFrame, CanvasTopBar, hubPath } from '../components/canvas/CanvasFrame'
import { EditTopBar, PipelineMoreMenu } from '../components/canvas/EditTopBar'
import { Palette, type PaletteChoice } from '../components/canvas/Palette'
import { ConfirmDialog } from '../components/common/ConfirmDialog'
import { DeletePipelineDialog } from '../components/common/DeletePipelineDialog'
import { EmptyState } from '../components/common/EmptyState'
import { ErrorState } from '../components/common/ErrorState'
import { Loading } from '../components/common/Loading'
import { RunDialog } from '../components/common/RunDialog'
import { ConfigPanel } from '../components/editor/ConfigPanel'
import { CopyToEnvDialog, NOT_VALID_TO_COPY } from '../components/editor/CopyToEnvDialog'
import { PipelineSettingsDialog } from '../components/editor/PipelineSettingsDialog'
import { PipelineRuns } from '../components/run/BottomPanel'
import { Button } from '../components/ui/button'
import { useToast } from '../components/ui/toast'
import { downloadText, toYaml, yamlFileName } from '../lib/download'
import { usePipelineEditor, type HistoryMode, type PipelineEditor, type SaveState } from '../lib/editor'
import { buildGraph, DEFAULT_PORT, imageBase, nodeSize, parseLayout, type GraphEdge, type Point, type StepNodeData } from '../lib/graph'
import { RANK_SEP } from '../lib/layout'
import { compatible, feedsParallel } from '../lib/media'
import { addNode, autoLayout, connect, disconnect, nextNodeId, removeNodes, setPositions, type Doc } from '../lib/pipelineDoc'
import { parseRillRef, useRills, useRillsOf, useRun } from '../lib/queries'
import { RunCanvas } from './RunCanvas'
import type { Descriptor, PipelineNode, RillSummary } from '../lib/types'

const seg = encodeURIComponent

// The nodes of a spec that has none (nodes absent or null, as the API and
// MCP can store it): one array, so that its identity holds across renders.
const NO_NODES: PipelineNode[] = []

// PipelineCanvas is the full-screen pipeline canvas: the pipeline in edit
// mode, or run mode when the route names a run.
export function PipelineCanvas() {
  const { project = '', env = '', pipeline = '', run } = useParams()
  if (run) return <RunCanvas project={project} env={env} pipeline={pipeline} run={run} />
  return <PipelineMode project={project} env={env} pipeline={pipeline} />
}

// PipelineMode opens the pipeline in the editor: every change is saved
// and applied. With ?new=1 it is a new pipeline that its first save
// creates; the parameter is dropped once that save is applied (or once a
// pipeline already stored under the name is opened instead), and the
// editor (with its undo history) goes on.
function PipelineMode({ project, env, pipeline }: { project: string; env: string; pipeline: string }) {
  const [search, setSearch] = useSearchParams()
  const isNew = search.get('new') === '1'
  // Whether this pipeline was opened as new, kept after ?new=1 is dropped
  // so that the editor is not made again.
  const target = `${project}/${env}/${pipeline}`
  // Why Back asks before leaving: a save that failed, or a document
  // without nodes that cannot be saved over the stored pipeline.
  const [leaving, setLeaving] = useState<'failed' | 'empty' | null>(null)
  const [opened, setOpened] = useState({ target, create: isNew })
  if (opened.target !== target) {
    // Another pipeline: what was asked about the last one is dropped.
    setOpened({ target, create: isNew })
    setLeaving(null)
  }
  const create = opened.target === target ? opened.create : isNew
  const ed = usePipelineEditor(project, env, pipeline, { create })
  const navigate = useNavigate()
  const { toast } = useToast()
  // The pipeline the route names now ('' once the page is gone): an answer
  // that comes after the route moved on navigates nowhere.
  const current = useRef(target)
  useEffect(() => {
    current.current = target
    return () => {
      current.current = ''
    }
  }, [target])
  const stillOn = useCallback((t: string) => current.current === t, [])

  const created = ed.save.kind === 'applied' || ed.save.kind === 'invalid'
  useEffect(() => {
    if (!isNew || !(created || ed.existed)) return
    if (ed.existed) toast({ title: `Pipeline "${pipeline}" already exists; opened it.` })
    setSearch(
      (prev) => {
        const next = new URLSearchParams(prev)
        next.delete('new')
        return next
      },
      { replace: true },
    )
  }, [isNew, created, ed.existed, pipeline, setSearch, toast])

  if (ed.status === 'ready' && ed.doc) {
    const hub = hubPath(project, env, 'pipelines')
    const nodes = ed.doc.spec.nodes?.length ?? 0
    // Back saves first and leaves once nothing is unsaved. A document
    // without nodes of a pipeline not stored has nothing to keep and just
    // leaves; otherwise Back asks: the save failed, or the document has no
    // nodes and the stored pipeline keeps its own.
    const back = async () => {
      const saved = await ed.flush()
      if (!stillOn(target)) return
      if (saved || (nodes === 0 && !ed.exists)) navigate(hub)
      else setLeaving(nodes === 0 ? 'empty' : 'failed')
    }
    const why = ed.save.kind === 'error' || ed.save.kind === 'conflict' ? ed.save.message : 'the save did not finish.'
    const leaveBody =
      leaving === 'empty'
        ? 'A pipeline needs at least one node, so this change was not saved; the stored pipeline keeps its nodes. To remove the pipeline, use Delete pipeline.'
        : `The last changes to this pipeline were not saved: ${why}`
    return (
      <>
        <Editing project={project} env={env} pipeline={pipeline} ed={ed} isNew={isNew} onBack={() => void back()} stillHere={() => stillOn(target)} />
        <ConfirmDialog
          open={leaving !== null}
          onOpenChange={(o) => {
            if (!o) setLeaving(null)
          }}
          title="Leave without saving?"
          body={leaveBody}
          cancelLabel="Stay"
          confirmLabel="Leave"
          destructive
          onConfirm={() => {
            // Told in this dialog: no toast says it again as the editor leaves.
            if (leaving === 'empty') ed.forgetUnsaved()
            navigate(hub)
          }}
        />
      </>
    )
  }

  const header = <CanvasTopBar project={project} env={env} pipeline={pipeline} back="pipelines" />
  let body: ReactNode
  if (ed.status === 'missing') {
    body = (
      <EmptyState
        icon={SearchX}
        title="Pipeline not found"
        body={`There is no pipeline ${pipeline} in ${env}. It may have been deleted.`}
        action={
          <Button asChild variant="outline" size="sm">
            <Link to={hubPath(project, env, 'pipelines')}>Back to pipelines</Link>
          </Button>
        }
        className="m-8"
      />
    )
  } else if (ed.status === 'error') {
    body = <ErrorState title="The pipeline cannot be read" error={ed.error} className="m-8" />
  } else body = <Loading label="Loading pipeline…" className="h-full" />
  return <CanvasFrame header={header}>{body}</CanvasFrame>
}

// summaryDescriptor is what the rills list says of the version ref names,
// as a descriptor: enough to draw a card until the version's own
// descriptor is read. The list's title and category are its newest
// version's.
function summaryDescriptor(list: RillSummary[] | undefined, ref: string): Descriptor | undefined {
  const r = parseRillRef(ref)
  const rill = r ? list?.find((x) => x.name === r.name) : undefined
  const ports = rill?.ports.find((p) => p.version === r?.version)
  if (!rill || !ports) return undefined
  return {
    name: rill.name,
    version: ports.version,
    category: rill.category,
    title: rill.title,
    input: ports.input ? (ports.input.mediaType ? { mediaType: ports.input.mediaType } : {}) : null,
    outputs: ports.outputs.map((o) => (o.mediaType ? { name: o.name, mediaType: o.mediaType } : { name: o.name })),
    dynamicOutputs: ports.dynamicOutputs,
  }
}

// successor is the node that took selected's place between prev and next:
// the one new id at selected's index, when exactly one id is new; null
// otherwise.
function successor(prev: PipelineNode[], next: PipelineNode[], selected: string): string | null {
  const i = prev.findIndex((n) => n.id === selected)
  const prevIds = new Set(prev.map((n) => n.id))
  const fresh = next.filter((n) => !prevIds.has(n.id))
  return i >= 0 && fresh.length === 1 && next[i]?.id === fresh[0].id ? fresh[0].id : null
}

// changesGraph reports whether next has other node ids (or order) or other
// edges than prev.
function changesGraph(prev: Doc, next: Doc): boolean {
  const ids = (d: Doc) => JSON.stringify((d.spec.nodes ?? []).map((n) => n.id))
  const edges = (d: Doc) => JSON.stringify(d.spec.edges ?? [])
  return ids(prev) !== ids(next) || edges(prev) !== edges(next)
}

// placeNew is where a new card goes: right of the rightmost card, level
// with it; the origin on an empty canvas.
function placeNew(nodes: StepNodeData[]): Point {
  let right: StepNodeData | undefined
  for (const n of nodes) if (!right || n.position.x + nodeSize(n).width > right.position.x + nodeSize(right).width) right = n
  if (!right) return { x: 0, y: 0 }
  return { x: right.position.x + nodeSize(right).width + RANK_SEP, y: right.position.y }
}

// runBlocked is why Run cannot start now, undefined when it can.
function runBlocked(ed: PipelineEditor): string | undefined {
  if ((ed.doc?.spec.nodes ?? []).length === 0) return 'Add a node to save.'
  if (ed.dirty || ed.save.kind === 'pending' || ed.save.kind === 'saving') return 'Save pending'
  if (ed.save.kind === 'invalid') return 'The pipeline is not valid'
  return undefined
}

interface EditingProps {
  project: string
  env: string
  pipeline: string
  ed: PipelineEditor
  // Opened as new and not yet saved (?new=1 still in the route).
  isNew: boolean
  onBack: () => void
  // Whether the route still names this pipeline.
  stillHere: () => boolean
}

// NO_NODES_BLOCKED is why what needs a saved pipeline cannot be done on
// a document without nodes.
const NO_NODES_BLOCKED = 'Add a node first: a pipeline without nodes is not saved.'

// copyBlocked is why the pipeline cannot be copied now, undefined when it
// can: only a pipeline in the bundle (a write of it landed), and valid,
// is copied.
function copyBlocked(ed: PipelineEditor, isNew: boolean): string | undefined {
  if ((ed.doc?.spec.nodes ?? []).length === 0) return NO_NODES_BLOCKED
  if (isNew && !ed.exists) return 'The pipeline is not saved yet.'
  if (ed.save.kind === 'invalid') return NOT_VALID_TO_COPY
  return undefined
}

// Editing is the canvas in edit mode: cards are added from the palette,
// dragged, connected and deleted, and every change goes to the editor.
function Editing({ project, env, pipeline, ed, isNew, onBack, stillHere }: EditingProps) {
  const doc = ed.doc!
  const spec = doc.spec
  const specNodes = spec.nodes ?? NO_NODES
  const list = useRills()
  const rills = useRillsOf(specNodes.flatMap((n) => (n.rill ? [n.rill] : [])))
  const { toast } = useToast()
  const [selected, setSelected] = useState<string | null>(null)
  // The nodes the selection was last checked against. When the selected
  // node is gone after a change (an undo of its rename, say) and exactly
  // one new id took its place in the list, the selection follows it;
  // otherwise the panel closes. Adjusted while rendering, so that the
  // panel is not unmounted in between.
  const [seenNodes, setSeenNodes] = useState(specNodes)
  if (seenNodes !== specNodes) {
    setSeenNodes(specNodes)
    if (selected && !specNodes.some((n) => n.id === selected)) setSelected(successor(seenNodes, specNodes, selected))
  }
  const [adding, setAdding] = useState(false)
  const [running, setRunning] = useState(false)
  const [settings, setSettings] = useState(false)
  const [copying, setCopying] = useState(false)
  const [deleting, setDeleting] = useState(false)
  const navigate = useNavigate()

  // A version's own descriptor, else what the list says of it. A
  // reference waits for its descriptor only when the list cannot stand in;
  // an error (a 404 for a rill not installed) leaves its node drawn as
  // missing.
  const descriptors: Record<string, Descriptor | undefined> = {}
  let waiting = false
  for (const { ref, query } of rills) {
    const fallback = summaryDescriptor(list.data, ref)
    descriptors[ref] = query.data?.descriptor ?? fallback
    if (parseRillRef(ref) !== null && query.isPending && !fallback) waiting = true
  }
  const descriptorsKey = `${list.dataUpdatedAt}|` + rills.map(({ ref, query }) => `${ref}:${query.dataUpdatedAt}:${query.status}`).join('|')
  const annotations = doc.metadata.annotations
  const graph = useMemo(
    () => buildGraph(spec, descriptors, parseLayout(annotations)),
    // descriptorsKey stands for descriptors, which is rebuilt on every
    // render.
    [spec, annotations, descriptorsKey],
  )

  // The node the operator's verdict names is drawn as failed.
  const save: SaveState = ed.save.kind === 'idle' && specNodes.length === 0 ? { kind: 'empty' } : ed.save
  const problemNode = save.kind === 'invalid' ? save.node : undefined
  const problem = save.kind === 'invalid' ? save.message : ''
  const nodes = useMemo<CanvasNode[]>(
    () => graph.nodes.map((n) => (n.id === problemNode ? { ...n, problem } : n)),
    [graph, problemNode, problem],
  )

  // The latest of what the handlers read, so that they stay the same
  // functions while the document changes.
  const live = useRef({ ed, graph, descriptors, specNodes })
  live.current = { ed, graph, descriptors, specNodes }

  // frozen is d with every card's drawn position stored: a pipeline
  // without a (full) layout is placed by dagre, which would move the
  // cards on any edit of its graph.
  const frozen = useCallback((d: Doc): Doc => setPositions(d, Object.fromEntries(live.current.graph.nodes.map((n) => [n.id, n.position]))), [])

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (!(e.metaKey || e.ctrlKey) || e.altKey || e.key.toLowerCase() !== 'z' || !undoKeyTarget(e.target)) return
      e.preventDefault()
      if (e.shiftKey) live.current.ed.redo()
      else live.current.ed.undo()
    }
    document.addEventListener('keydown', onKey)
    return () => document.removeEventListener('keydown', onKey)
  }, [])

  const add = (choice: PaletteChoice) => {
    const base = 'rill' in choice ? (parseRillRef(choice.rill)?.name ?? 'node') : imageBase(choice.image)
    const id = nextNodeId(doc, base)
    const node: PipelineNode = 'rill' in choice ? { id, rill: choice.rill } : { id, image: choice.image }
    // Every card keeps where it is drawn now, placed by dagre or not.
    const keep = Object.fromEntries(graph.nodes.map((n) => [n.id, n.position]))
    ed.change(setPositions(addNode(doc, node), { ...keep, [id]: placeNew(graph.nodes) }))
    setSelected(id)
  }

  const onMove = useCallback(
    (positions: Record<string, Point>) => {
      live.current.ed.change((d) => setPositions(frozen(d), positions), { history: 'push' })
    },
    [frozen],
  )

  const onConnect = useCallback(
    (edge: CanvasConnection) => {
      const d = live.current.ed.doc
      if (!d) return
      const next = connect(frozen(d), edge)
      if ('error' in next) toast({ title: next.error, variant: 'destructive' })
      else live.current.ed.change(next)
    },
    [toast, frozen],
  )

  const onDeleteNodes = useCallback(
    (ids: string[]) => {
      live.current.ed.change((d) => removeNodes(frozen(d), ids))
      setSelected((s) => (s && ids.includes(s) ? null : s))
    },
    [frozen],
  )

  const onDeleteEdges = useCallback(
    (edges: GraphEdge[]) => {
      live.current.ed.change((d) => edges.reduce((acc, e) => disconnect(acc, e), frozen(d)))
    },
    [frozen],
  )

  // A connection is refused here where the engine would refuse it: a node
  // feeding itself, a second edge into one input (connect, findCycle and
  // checkEdges), and, where both media types are known, incompatible
  // types (compatible) or anything but records into a parallel node
  // (feedsParallel). On drop, connect's refusals are told in a toast as
  // well; the engine's verdict on save decides the rest.
  const isValidConnection = useCallback((edge: CanvasConnection) => {
    const { graph: g, descriptors: ds, specNodes: sn, ed: e } = live.current
    if (edge.from === edge.to) return false
    if ((e.doc?.spec.edges ?? []).some((x) => x.to === edge.to)) return false
    const from = g.nodes.find((n) => n.id === edge.from)
    const to = g.nodes.find((n) => n.id === edge.to)
    if (!from || !to) return true
    const out = from.outputs.find((p) => p.name === (edge.port || DEFAULT_PORT))?.mediaType
    const target = sn.find((n) => n.id === edge.to)
    const parallel = !!target?.parallel || !!(target?.rill && ds[target.rill]?.parallel)
    if (parallel && !feedsParallel(out)) return false
    return compatible(out, to.input?.mediaType)
  }, [])

  // A panel change that alters node ids or edges keeps every card where it
  // is drawn (as the canvas's own edits do through frozen): a renamed node
  // keeps its old id's place.
  const onPanelChange = (next: Doc, o?: { history?: HistoryMode }) => {
    if (!changesGraph(doc, next)) {
      ed.change(next, o)
      return
    }
    const drawn = new Map(graph.nodes.map((n) => [n.id, n.position]))
    const nextIds = new Set(next.spec.nodes.map((n) => n.id))
    const keep: Record<string, Point> = {}
    next.spec.nodes.forEach((n, i) => {
      const before = specNodes[i]
      const at = drawn.get(n.id) ?? (before && !nextIds.has(before.id) ? drawn.get(before.id) : undefined)
      if (at) keep[n.id] = at
    })
    ed.change(setPositions(next, keep), o)
  }

  const autoLayoutAll = () => {
    ed.change(autoLayout(doc, Object.fromEntries(graph.nodes.map((n) => [n.id, nodeSize(n)]))))
  }

  // Run starts only once the current document is saved.
  const run = async () => {
    if (await ed.flush()) setRunning(true)
  }

  // A copy is of the saved pipeline: the document is saved first, and a
  // failed save copies nothing.
  const loadForCopy = async (): Promise<Doc> => {
    const e = live.current.ed
    const d = e.doc
    if (!d || !(await e.flush())) throw new Error('Not copied: the latest changes to this pipeline could not be saved. The top bar says why.')
    return d
  }

  // A document toYaml refuses (nested past its limit) downloads nothing.
  const download = () => {
    let text: string
    try {
      text = toYaml(doc)
    } catch {
      toast({ title: 'Could not write the YAML file.', variant: 'destructive' })
      return
    }
    downloadText(yamlFileName(pipeline), text)
  }

  const node = selected ? graph.nodes.find((n) => n.id === selected) : undefined
  const specNode = selected ? specNodes.find((n) => n.id === selected) : undefined

  let content: ReactNode
  if (specNodes.length === 0) {
    content = (
      <EmptyState
        icon={GitBranch}
        title="Add the first node"
        body="Pick an installed rill or a custom image. The pipeline is saved once it has a node."
        action={
          <Button size="sm" onClick={() => setAdding(true)}>
            <Plus />
            Choose a rill or image
          </Button>
        }
        className="m-8"
      />
    )
  } else if (waiting) {
    content = <Loading label="Loading rills…" className="h-full" />
  } else {
    content = (
      <Canvas
        nodes={nodes}
        edges={graph.edges}
        onSelect={setSelected}
        selectedId={node ? selected : null}
        editable
        onMove={onMove}
        onConnect={onConnect}
        onDeleteNodes={onDeleteNodes}
        onDeleteEdges={onDeleteEdges}
        isValidConnection={isValidConnection}
      />
    )
  }

  const header = (
    <EditTopBar
      project={project}
      env={env}
      pipeline={pipeline}
      onBack={onBack}
      save={save}
      exists={ed.exists && ed.dirty}
      onRetry={ed.retry}
      onAdd={() => setAdding(true)}
      onAutoLayout={autoLayoutAll}
      canUndo={ed.canUndo}
      canRedo={ed.canRedo}
      onUndo={ed.undo}
      onRedo={ed.redo}
      runBlocked={runBlocked(ed)}
      onRun={() => void run()}
      more={
        <PipelineMoreMenu
          onSettings={() => setSettings(true)}
          onCopy={() => setCopying(true)}
          copyBlocked={copyBlocked(ed, isNew)}
          onDownload={download}
          downloadBlocked={specNodes.length === 0 ? NO_NODES_BLOCKED : undefined}
          onDelete={() => setDeleting(true)}
          deleteBlocked={isNew && !ed.exists ? 'The pipeline is not saved yet: there is nothing to delete.' : undefined}
        />
      }
    />
  )

  return (
    <>
      <CanvasFrame
        header={header}
        right={
          node && specNode ? (
            <ConfigPanel
              project={project}
              env={env}
              doc={doc}
              nodeId={specNode.id}
              onChange={onPanelChange}
              onRename={setSelected}
              onClose={() => setSelected(null)}
            />
          ) : undefined
        }
        bottom={
          <div className="flex h-full flex-col">
            <div className="flex h-9 shrink-0 items-center border-b px-3 text-xs font-medium">Runs</div>
            <div className="min-h-0 flex-1 overflow-y-auto">
              <PipelineRuns project={project} env={env} pipeline={pipeline} />
            </div>
          </div>
        }
      >
        {content}
      </CanvasFrame>
      <Palette
        open={adding}
        onOpenChange={setAdding}
        rills={list.data}
        loading={list.isPending}
        error={list.isError ? list.error : undefined}
        onRetry={() => void list.refetch()}
        onPick={add}
      />
      <RunDialog project={project} env={env} pipeline={pipeline} open={running} onOpenChange={setRunning} />
      <PipelineSettingsDialog doc={doc} open={settings} onOpenChange={setSettings} onChange={(next) => ed.change(next)} />
      <CopyToEnvDialog project={project} env={env} name={pipeline} open={copying} onOpenChange={setCopying} load={loadForCopy} />
      {/* Deleting drops every save not yet sent, waits for one in flight,
          and the editor writes the pipeline never again: a late save would
          make it anew. The delete is conditional on the revision the
          editor holds then. The canvas then goes back to the list, unless
          the server refused the delete: then nothing was deleted, the
          canvas stays and the editor saves again (and reads the pipeline
          again when it was changed elsewhere). */}
      <DeletePipelineDialog
        project={project}
        env={env}
        name={pipeline}
        open={deleting}
        onOpenChange={setDeleting}
        before={() => live.current.ed.discard()}
        revision={() => live.current.ed.objectRevision()}
        after={() => {
          if (stillHere()) navigate(hubPath(project, env, 'pipelines'))
        }}
        refused={() => live.current.ed.resume()}
        changed={() => live.current.ed.resume({ read: true })}
      />
    </>
  )
}

// RunRedirect sends /projects/:p/:e/runs/:run to its pipeline's canvas
// in run mode.
export function RunRedirect() {
  const { project = '', env = '', run = '' } = useParams()
  const q = useRun(project, env, run)
  if (q.isPending) return <Loading className="h-screen" label="Opening run…" />
  if (q.isError) {
    return (
      <div className="mx-auto max-w-xl p-8">
        <ErrorState title="This run cannot be read" error={q.error} onRetry={() => void q.refetch()} />
        <div className="mt-4 text-center">
          <Button asChild variant="link" size="sm">
            <Link to={hubPath(project, env, 'runs')}>Back to runs</Link>
          </Button>
        </div>
      </div>
    )
  }
  return <Navigate to={`/projects/${seg(project)}/${seg(env)}/pipelines/${seg(q.data.pipeline)}/runs/${seg(q.data.uid)}`} replace />
}
