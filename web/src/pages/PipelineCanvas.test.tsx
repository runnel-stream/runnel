import { act, cleanup, fireEvent, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, onTestFinished, vi } from 'vitest'
import type { CanvasProps } from '../components/canvas/Canvas'
import { Editor, SAVE_DEBOUNCE_MS } from '../lib/editor'
import { LAYOUT_KEY } from '../lib/layout'
import type { BundleWriteResult, Descriptor, PipelineGet, PipelineObject, PipelineSpec, ProjectSummary, RillDetail, RillSummary, RunsPage } from '../lib/types'
import { location, navigateTo, navigationType, renderApp } from '../test/render'
import { FakeEventSource, mockFetch, type MockAnswer, type MockRequest, type Route } from '../test/server'

// The props the page last gave the canvas: edits are driven through them,
// as jsdom lays out no handles to drag between.
const canvas = vi.hoisted(() => ({ props: undefined as CanvasProps | undefined }))
vi.mock('../components/canvas/Canvas', async (importOriginal) => {
  const mod = await importOriginal<typeof import('../components/canvas/Canvas')>()
  return {
    ...mod,
    Canvas: (p: CanvasProps) => {
      canvas.props = p
      return <mod.Canvas {...p} />
    },
  }
})

// toYaml, made to throw when a test asks.
const yaml = vi.hoisted(() => ({ fail: false }))
vi.mock('../lib/download', async (importOriginal) => {
  const mod = await importOriginal<typeof import('../lib/download')>()
  return {
    ...mod,
    toYaml: (d: Parameters<typeof mod.toYaml>[0]) => {
      if (yaml.fail) throw new Error('too deeply nested to write as YAML')
      return mod.toYaml(d)
    },
  }
})

function props(): CanvasProps {
  if (!canvas.props) throw new Error('no canvas drawn')
  return canvas.props
}

const projects: ProjectSummary[] = [{ name: 'p', environments: [{ name: 'dev', namespace: 'p-dev', phase: 'Ready', message: '', appliedRevision: 1 }] }]

const spec: PipelineSpec = {
  nodes: [
    { id: 'fetch', rill: 'http@1.2.0', config: { url: 'https://example.test/feed', retries: 3 }, nodeClass: 'small', resources: { requests: { cpu: '250m' }, limits: { memory: '512Mi' } } },
    { id: 'shape', image: 'ghcr.io/acme/shape:2.0', input: {}, outputs: ['rows', 'rejects'] },
    { id: 'store', rill: 'gone@0.1.0' },
  ],
  edges: [
    { from: 'fetch', to: 'shape' },
    { from: 'shape', port: 'rows', to: 'store' },
  ],
}

// objRev is the object revision the mocks give with Bundle revision n.
const objRev = (n: number) => n.toString(16).padStart(16, '0')

const pipelineGet = (over: Partial<PipelineGet> = {}, s: PipelineSpec = spec): PipelineGet => ({
  object: { apiVersion: 'runnel.stream/v1alpha1', kind: 'Pipeline', metadata: { name: 'etl' }, spec: s },
  valid: true,
  message: '',
  revision: 2,
  appliedRevision: 2,
  objectRevision: objRev(2),
  ...over,
})

const httpDescriptor: Descriptor = { name: 'http', version: '1.2.0', category: 'source', title: 'HTTP fetch', outputs: ['body'] }

const http: RillDetail = {
  name: 'http',
  registry: 'main',
  version: '1.2.0',
  image: 'reg.test/http@sha256:1',
  installed: '2026-12-01T00:00:00Z',
  descriptor: httpDescriptor,
  usedBy: [],
}

const httpSummary: RillSummary = {
  name: 'http',
  registry: 'main',
  title: 'HTTP fetch',
  description: 'Reads a URL',
  category: 'source',
  versions: ['1.0.0', '1.2.0'],
  needs: [],
  network: true,
  ports: [
    { version: '1.0.0', input: null, outputs: [{ name: 'body', mediaType: '' }], dynamicOutputs: false, hasConfigSchema: false },
    { version: '1.2.0', input: null, outputs: [{ name: 'body', mediaType: '' }], dynamicOutputs: false, hasConfigSchema: false },
  ],
}

const runsPage: RunsPage = {
  runs: [
    { uid: 'uid-1', name: 'etl-abc', project: 'p', environment: 'dev', pipeline: 'etl', phase: 'succeeded', message: '', summary: '', startedBy: { via: 'console' }, createdAt: null, startedAt: '2026-12-14T10:00:00Z', endedAt: '2026-12-14T10:01:00Z', nodes: 3, nodesDone: 3, bytes: 0, live: false },
  ],
  next: '',
}

function routes(over: Record<string, Route> = {}) {
  return mockFetch({
    'GET /api/ping': { body: { version: 'v1' } },
    'GET /api/projects': { body: projects },
    'GET /api/envs/p/dev/pipelines/etl': { body: pipelineGet() },
    'GET /api/rills': { body: [httpSummary] },
    'GET /api/rills/http/1.2.0': { body: http },
    'GET /api/rills/gone/0.1.0': { status: 404, body: { error: 'rill gone@0.1.0 is not installed' } },
    'GET /api/runs': { body: runsPage },
    ...over,
  })
}

// A download revokes its object URL 60 s later, after its test has ended:
// that timer finds this no-op for the rest of the file, never a missing
// function (jsdom has none).
Object.assign(URL, { revokeObjectURL: () => {} })

beforeEach(() => {
  FakeEventSource.install()
  canvas.props = undefined
  yaml.fail = false
})
afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
})

describe('pipeline canvas', () => {
  it('draws every node, a missing rill among them, with its ports', async () => {
    const f = routes()
    renderApp('/projects/p/dev/pipelines/etl')
    const fetch = await screen.findByTestId('step-fetch')
    expect(within(fetch).getByText('HTTP fetch')).toBeInTheDocument()
    expect(within(fetch).getByText('source')).toBeInTheDocument()
    // The descriptor declares "body"; the edge without a port leaves from
    // the default port, which is added.
    expect(within(fetch).getByText('body')).toBeInTheDocument()
    expect(within(fetch).getByText('output')).toBeInTheDocument()
    const shape = screen.getByTestId('step-shape')
    expect(within(shape).getByText('shape:2.0')).toBeInTheDocument()
    expect(within(shape).getByText('rows')).toBeInTheDocument()
    expect(within(shape).getByText('rejects')).toBeInTheDocument()
    const store = screen.getByTestId('step-store')
    expect(within(store).getByText('gone')).toBeInTheDocument()
    expect(within(store).getByText('gone@0.1.0 is not installed')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Run' })).toBeEnabled()
    // One read per distinct rill.
    expect(f.callsTo('GET /api/rills/http/1.2.0')).toHaveLength(1)
  })

  it('lists the pipeline’s runs under the canvas and opens one on click', async () => {
    const f = routes()
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    const list = await screen.findByRole('list', { name: 'Runs of etl' })
    expect(f.callsTo('GET /api/runs')[0].url.searchParams.get('pipeline')).toBe('etl')
    expect(screen.queryByText(/will be listed here/)).not.toBeInTheDocument()
    await user.click(within(list).getByRole('button', { name: /etl-abc/ }))
    expect(location()).toBe('/projects/p/dev/pipelines/etl/runs/uid-1')
  })

  it('shows the empty state for a pipeline without nodes', async () => {
    routes({ 'GET /api/envs/p/dev/pipelines/etl': { body: pipelineGet({}, { nodes: [] }) } })
    renderApp('/projects/p/dev/pipelines/etl')
    expect(await screen.findByText('Add the first node')).toBeInTheDocument()
  })

  it('shows the operator’s message and a disabled Run for an invalid pipeline', async () => {
    routes({ 'GET /api/envs/p/dev/pipelines/etl': { body: pipelineGet({ valid: false, message: 'edge shape.rows -> store: node "store" has no input' }) } })
    renderApp('/projects/p/dev/pipelines/etl')
    const status = await screen.findByRole('status', { name: 'Save status' })
    expect(within(status).getByText('edge shape.rows -> store: node "store" has no input')).toBeInTheDocument()
    expect(within(await screen.findByTestId('step-store')).getByText('edge shape.rows -> store: node "store" has no input')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Run' })).toBeDisabled()
  })

  it('opens the config panel of the node selected, and closes it', async () => {
    routes()
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    // A plain click: user-event's mousedown has no view, which d3-zoom
    // (React Flow's pane) reads.
    fireEvent.click(await screen.findByTestId('step-fetch'))
    const panel = await screen.findByRole('complementary', { name: 'Node fetch' })
    expect(within(panel).getByRole('textbox', { name: 'Node name' })).toHaveValue('fetch')
    expect(within(panel).getByText('HTTP fetch')).toBeInTheDocument()
    expect(JSON.parse((within(panel).getByRole('textbox', { name: 'Config (JSON)' }) as HTMLTextAreaElement).value)).toEqual({
      url: 'https://example.test/feed',
      retries: 3,
    })
    await user.click(within(panel).getByRole('tab', { name: 'Runtime' }))
    expect(within(panel).getByRole('textbox', { name: 'CPU request' })).toHaveValue('250m')
    expect(within(panel).getByRole('textbox', { name: 'Memory limit' })).toHaveValue('512Mi')
    await user.click(within(panel).getByRole('button', { name: 'Close' }))
    expect(screen.queryByRole('complementary', { name: 'Node fetch' })).not.toBeInTheDocument()
  })

  it('says a node’s rill cannot be read in its panel', async () => {
    routes()
    renderApp('/projects/p/dev/pipelines/etl')
    fireEvent.click(await screen.findByTestId('step-store'))
    const panel = await screen.findByRole('complementary', { name: 'Node store' })
    expect(await within(panel).findByText(/Rill gone@0.1.0 is not installed/)).toBeInTheDocument()
    expect(within(panel).getByRole('button', { name: 'Show and edit as JSON' })).toBeInTheDocument()
  })

  it('opens the panel of a node just added, and follows a rename made in it', async () => {
    const p = puts(ok(3))
    const f = routes({ [PUT]: p.route })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-fetch')
    await user.click(screen.getByRole('button', { name: 'Add node' }))
    const palette = await screen.findByRole('dialog', { name: 'Add a node' })
    await user.click(await within(palette).findByRole('option', { name: /HTTP fetch/ }))
    const panel = await screen.findByRole('complementary', { name: 'Node http' })
    const name = within(panel).getByRole('textbox', { name: 'Node name' })
    await user.clear(name)
    await user.type(name, 'feed{Enter}')
    expect(await screen.findByRole('complementary', { name: 'Node feed' })).toBeInTheDocument()
    expect(await screen.findByTestId('step-feed')).toBeInTheDocument()
    await saved(f, 1)
    expect(p.last().spec.nodes.map((n) => n.id)).toEqual(['fetch', 'shape', 'store', 'feed'])
  })

  it('opens the run dialog from Run', async () => {
    routes()
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await user.click(await screen.findByRole('button', { name: 'Run' }))
    expect(await screen.findByRole('dialog', { name: 'Run etl' })).toBeInTheDocument()
  })

  it('says when the pipeline does not exist', async () => {
    routes({ 'GET /api/envs/p/dev/pipelines/etl': { status: 404, body: { error: 'no pipeline etl' } } })
    renderApp('/projects/p/dev/pipelines/etl')
    expect(await screen.findByText('Pipeline not found')).toBeInTheDocument()
    const back = screen.getAllByRole('link', { name: 'Back to pipelines' })
    expect(back).toHaveLength(2)
    for (const a of back) expect(a).toHaveAttribute('href', '/projects/p/dev?tab=pipelines')
  })

  it('shows an error state when the pipeline cannot be read', async () => {
    routes({ 'GET /api/envs/p/dev/pipelines/etl': { status: 500, body: { error: 'apiserver down' } } })
    renderApp('/projects/p/dev/pipelines/etl')
    expect(await screen.findByText('The pipeline cannot be read')).toBeInTheDocument()
    expect(screen.getByText('apiserver down')).toBeInTheDocument()
  })
})

// --- editing ---

const PUT = 'PUT /api/envs/p/dev/bundle/pipeline/etl'

function ok(revision: number, more: Partial<BundleWriteResult> = {}): MockAnswer {
  return { body: { revision, applied: true, message: '', valid: true, validMessage: '', objectRevision: objRev(revision), ...more } }
}

// puts answers PUTs from answers in order (the last repeating); 'hold'
// keeps an answer until release.
function puts(...answers: (MockAnswer | 'hold')[]) {
  const bodies: PipelineObject[] = []
  let release: (a: MockAnswer) => void = () => {}
  let i = 0
  const route = (req: MockRequest): MockAnswer | Promise<MockAnswer> => {
    bodies.push(JSON.parse(req.body ?? 'null') as PipelineObject)
    const a = answers[Math.min(i++, answers.length - 1)]
    if (a === 'hold') return new Promise<MockAnswer>((r) => (release = r))
    return a
  }
  return { route, bodies, last: () => bodies[bodies.length - 1], release: (a: MockAnswer) => release(a) }
}

// An editable pipeline: a writes CSV; j takes JSON; par is parallel.
const editSpec: PipelineSpec = {
  nodes: [
    { id: 'a', image: 'reg.test/a:1', outputs: [{ name: 'output', mediaType: 'text/csv' }] },
    { id: 'b', image: 'reg.test/b:1', input: {} },
    { id: 'j', image: 'reg.test/j:1', input: { mediaType: 'application/json' } },
    { id: 'par', image: 'reg.test/par:1', input: {}, parallel: { maxReplicas: 2 } },
  ],
}

function editRoutes(put: Route, s: PipelineSpec = editSpec, over: Record<string, Route> = {}) {
  return routes({ 'GET /api/envs/p/dev/pipelines/etl': { body: pipelineGet({}, s) }, [PUT]: put, ...over })
}

function layoutOf(o: PipelineObject): Record<string, { x: number; y: number }> {
  return JSON.parse(o.metadata.annotations?.[LAYOUT_KEY] ?? '{}') as Record<string, { x: number; y: number }>
}

const saved = (f: ReturnType<typeof mockFetch>, n: number) => waitFor(() => expect(f.callsTo(PUT)).toHaveLength(n), { timeout: 3000 })

describe('editing the pipeline', () => {
  it('adds rills from the palette at their newest version, with ids from the rill’s name', async () => {
    const p = puts(ok(3))
    const f = routes({ [PUT]: p.route })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-fetch')
    for (let i = 0; i < 2; i++) {
      await user.click(screen.getByRole('button', { name: 'Add node' }))
      const palette = await screen.findByRole('dialog', { name: 'Add a node' })
      await user.click(await within(palette).findByRole('option', { name: /HTTP fetch/ }))
    }
    expect(await screen.findByTestId('step-http-2')).toBeInTheDocument()
    // Nothing is sent before the debounce.
    expect(f.callsTo(PUT)).toHaveLength(0)
    await saved(f, 1)
    const body = p.last()
    expect(f.callsTo(PUT)[0].url.search).toBe('?wait=10')
    expect(body.spec.nodes.slice(3)).toEqual([
      { id: 'http', rill: 'http@1.2.0' },
      { id: 'http-2', rill: 'http@1.2.0' },
    ])
    const layout = layoutOf(body)
    expect(Object.keys(layout).sort()).toEqual(['fetch', 'http', 'http-2', 'shape', 'store'])
    // Each new node right of the rightmost.
    expect(layout['http'].x).toBeGreaterThan(Math.max(layout['fetch'].x, layout['shape'].x, layout['store'].x))
    expect(layout['http-2'].x).toBeGreaterThan(layout['http'].x)
    await waitFor(() => expect(screen.getByText('Applied')).toBeInTheDocument())
  })

  it('saves a node’s new position on drag end and nothing else', async () => {
    const p = puts(ok(3))
    const f = editRoutes(p.route)
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    const before = Object.fromEntries(props().nodes.map((n) => [n.id, n.position]))
    act(() => props().onMove?.({ a: { x: 512.4, y: 40 } }))
    await saved(f, 1)
    const layout = layoutOf(p.last())
    expect(layout.a).toEqual({ x: 512, y: 40 })
    // The other cards keep where they were drawn; only known nodes get a
    // position.
    expect(Object.keys(layout).sort()).toEqual(['a', 'b', 'j', 'par'])
    for (const id of ['b', 'j', 'par']) expect(layout[id]).toEqual({ x: Math.round(before[id].x), y: Math.round(before[id].y) })
    expect(p.last().spec).toEqual(editSpec)
  })

  it('connects ports, refuses what the engine would refuse, and deletes nodes and edges', async () => {
    const p = puts(ok(3))
    const f = editRoutes(p.route)
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    // text/csv into application/json, and into a parallel node.
    expect(props().isValidConnection?.({ from: 'a', port: 'output', to: 'j' })).toBe(false)
    expect(props().isValidConnection?.({ from: 'a', port: 'output', to: 'par' })).toBe(false)
    expect(props().isValidConnection?.({ from: 'a', port: 'output', to: 'b' })).toBe(true)
    // A node feeding itself.
    expect(props().isValidConnection?.({ from: 'b', port: 'output', to: 'b' })).toBe(false)
    act(() => props().onConnect?.({ from: 'a', port: 'output', to: 'b' }))
    await saved(f, 1)
    expect(p.last().spec.edges).toEqual([{ from: 'a', to: 'b' }])
    // The pipeline had no layout: a structural edit keeps every card where
    // it was drawn.
    expect(Object.keys(layoutOf(p.last())).sort()).toEqual(['a', 'b', 'j', 'par'])
    // b has its input now.
    expect(props().isValidConnection?.({ from: 'j', port: 'output', to: 'b' })).toBe(false)
    // A second edge into b is the engine's refusal, told in a toast.
    act(() => props().onConnect?.({ from: 'j', port: 'output', to: 'b' }))
    expect(await screen.findByText('Node "b" already has an incoming edge.')).toBeInTheDocument()

    // Backspace in a text field deletes nothing.
    const field = document.createElement('input')
    document.body.append(field)
    field.focus()
    fireEvent.click(screen.getByTestId('step-b'))
    fireEvent.keyDown(field, { key: 'Backspace' })
    expect(screen.getByTestId('step-b')).toBeInTheDocument()
    field.remove()

    fireEvent.keyDown(document.body, { key: 'Delete' })
    await waitFor(() => expect(screen.queryByTestId('step-b')).not.toBeInTheDocument())
    await saved(f, 2)
    expect(p.last().spec.nodes.map((n) => n.id)).toEqual(['a', 'j', 'par'])
    expect(p.last().spec.edges).toEqual([])

    act(() => props().onConnect?.({ from: 'a', port: 'output', to: 'par' }))
    act(() => props().onDeleteEdges?.([{ id: 'a.output->par', from: 'a', port: 'output', to: 'par' }]))
    fireEvent.click(screen.getByTestId('step-par'))
    fireEvent.keyDown(document.body, { key: 'Backspace' })
    await saved(f, 3)
    expect(p.last().spec.nodes.map((n) => n.id)).toEqual(['a', 'j'])
  })

  it('lays every node out on Auto layout', async () => {
    const p = puts(ok(3))
    const f = editRoutes(p.route)
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    await user.click(screen.getByRole('button', { name: 'Auto layout' }))
    await saved(f, 1)
    expect(Object.keys(layoutOf(p.last())).sort()).toEqual(['a', 'b', 'j', 'par'])
  })

  it('shows Saving… and then Applied, with Run disabled while the save is pending', async () => {
    const p = puts('hold')
    const f = editRoutes(p.route)
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    expect(screen.getByRole('button', { name: 'Run' })).toBeEnabled()
    act(() => props().onMove?.({ a: { x: 10, y: 10 } }))
    expect(screen.getByText('Saving…')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Run' })).toBeDisabled()
    expect(screen.getByTitle('Save pending')).toContainElement(screen.getByRole('button', { name: 'Run' }))
    await saved(f, 1)
    expect(screen.getByText('Saving…')).toBeInTheDocument()
    act(() => p.release(ok(3)))
    expect(await screen.findByText('Applied')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Run' })).toBeEnabled()
  })

  it('shows the operator’s verdict on the node it names and disables Run', async () => {
    const message = 'edge a.output -> b: node "b" has no input'
    const p = puts(ok(3, { valid: false, validMessage: message }))
    const f = editRoutes(p.route)
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    act(() => props().onMove?.({ a: { x: 10, y: 10 } }))
    await saved(f, 1)
    const status = await screen.findByRole('status', { name: 'Save status' })
    await waitFor(() => expect(within(status).getByText(message)).toBeInTheDocument())
    expect(within(screen.getByTestId('step-b')).getByText(message)).toBeInTheDocument()
    expect(screen.getByTestId('step-b')).toHaveAttribute('data-invalid', 'true')
    expect(screen.getByRole('button', { name: 'Run' })).toBeDisabled()
    expect(screen.getByTitle('The pipeline is not valid')).toContainElement(screen.getByRole('button', { name: 'Run' }))
  })

  it('shows a failed save’s message with Retry, which sends it again', async () => {
    const p = puts({ status: 500, body: { error: 'apiserver down' } }, ok(4))
    const f = editRoutes(p.route)
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    act(() => props().onMove?.({ a: { x: 10, y: 10 } }))
    await saved(f, 1)
    expect(await screen.findByText('apiserver down')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Run' })).toBeDisabled()
    await user.click(screen.getByRole('button', { name: 'Retry' }))
    await saved(f, 2)
    expect(await screen.findByText('Applied')).toBeInTheDocument()
  })

  it('flushes before starting a run', async () => {
    const flush = vi.spyOn(Editor.prototype, 'flush')
    editRoutes(puts(ok(3)).route)
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    await user.click(screen.getByRole('button', { name: 'Run' }))
    expect(flush).toHaveBeenCalledTimes(1)
    expect(await screen.findByRole('dialog', { name: 'Run etl' })).toBeInTheDocument()
  })

  it('undoes and redoes with Cmd/Ctrl+Z and Cmd/Ctrl+Shift+Z, not while typing', async () => {
    const undo = vi.spyOn(Editor.prototype, 'undo')
    const redo = vi.spyOn(Editor.prototype, 'redo')
    editRoutes(puts(ok(3)).route)
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    fireEvent.keyDown(document.body, { key: 'z', ctrlKey: true })
    expect(undo).toHaveBeenCalledTimes(1)
    fireEvent.keyDown(document.body, { key: 'z', metaKey: true })
    expect(undo).toHaveBeenCalledTimes(2)
    fireEvent.keyDown(document.body, { key: 'Z', metaKey: true, shiftKey: true })
    expect(redo).toHaveBeenCalledTimes(1)
    fireEvent.keyDown(document.body, { key: 'z', ctrlKey: true, shiftKey: true })
    expect(redo).toHaveBeenCalledTimes(2)
    const field = document.createElement('textarea')
    document.body.append(field)
    fireEvent.keyDown(field, { key: 'z', ctrlKey: true })
    expect(undo).toHaveBeenCalledTimes(2)
    field.remove()
  })

  it('undoes an edit, which is saved like any other', async () => {
    const p = puts(ok(3))
    const f = editRoutes(p.route)
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    act(() => props().onDeleteNodes?.(['b']))
    await waitFor(() => expect(screen.queryByTestId('step-b')).not.toBeInTheDocument())
    fireEvent.keyDown(document.body, { key: 'z', ctrlKey: true })
    expect(await screen.findByTestId('step-b')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Undo' })).toBeDisabled()
    expect(screen.getByRole('button', { name: 'Redo' })).toBeEnabled()
    // Back where it started: nothing to save.
    await new Promise((r) => setTimeout(r, 900))
    expect(f.callsTo(PUT)).toHaveLength(0)
  })

  it('flushes before going back', async () => {
    const flush = vi.spyOn(Editor.prototype, 'flush')
    const p = puts(ok(3))
    const f = editRoutes(p.route)
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    act(() => props().onMove?.({ a: { x: 10, y: 10 } }))
    await user.click(screen.getByRole('button', { name: 'Back to pipelines' }))
    expect(flush).toHaveBeenCalledTimes(1)
    // Sent at once, not after the debounce.
    expect(f.callsTo(PUT)).toHaveLength(1)
    await waitFor(() => expect(location()).toBe('/projects/p/dev?tab=pipelines'))
  })

  it('starts a new pipeline empty, sends nothing until a node, then drops ?new=1', async () => {
    const NEW_PUT = 'PUT /api/envs/p/dev/bundle/pipeline/fresh'
    const p = puts(ok(7))
    const f = routes({ [NEW_PUT]: p.route, 'GET /api/envs/p/dev/pipelines/fresh': { status: 404, body: { error: 'no pipeline fresh' } } })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/fresh?new=1')
    expect(await screen.findByText('Add the first node')).toBeInTheDocument()
    expect(within(screen.getByRole('status', { name: 'Save status' })).getByText('Add a node to save.')).toBeInTheDocument()
    // Read first, to write over nothing.
    expect(f.callsTo('GET /api/envs/p/dev/pipelines/fresh')).toHaveLength(1)
    expect(screen.getByRole('button', { name: 'Run' })).toBeDisabled()
    await user.click(screen.getByRole('button', { name: 'Choose a rill or image' }))
    const palette = await screen.findByRole('dialog', { name: 'Add a node' })
    await user.click(await within(palette).findByRole('option', { name: /HTTP fetch/ }))
    expect(await screen.findByTestId('step-http')).toBeInTheDocument()
    await waitFor(() => expect(f.callsTo(NEW_PUT)).toHaveLength(1), { timeout: 3000 })
    expect(p.last()).toMatchObject({ apiVersion: 'runnel.stream/v1alpha1', kind: 'Pipeline', metadata: { name: 'fresh' }, spec: { nodes: [{ id: 'http', rill: 'http@1.2.0' }] } })
    await waitFor(() => expect(location()).toBe('/projects/p/dev/pipelines/fresh'))
    expect(navigationType()).toBe('REPLACE')
    // The same editor goes on: its history is kept.
    expect(screen.getByRole('button', { name: 'Undo' })).toBeEnabled()
    expect(f.callsTo('GET /api/envs/p/dev/pipelines/fresh')).toHaveLength(1)
  })

  it('opens a pipeline that already exists under a ?new=1 name, writes nothing and drops the parameter', async () => {
    const f = routes({ [PUT]: ok(9) })
    renderApp('/projects/p/dev/pipelines/etl?new=1')
    expect(await screen.findByTestId('step-fetch')).toBeInTheDocument()
    expect(await screen.findByText('Pipeline "etl" already exists; opened it.')).toBeInTheDocument()
    await waitFor(() => expect(location()).toBe('/projects/p/dev/pipelines/etl'))
    expect(navigationType()).toBe('REPLACE')
    await new Promise((r) => setTimeout(r, 900))
    expect(f.callsTo(PUT)).toHaveLength(0)
    expect(screen.queryByText('Add the first node')).not.toBeInTheDocument()
  })

  it('stays on the canvas when Back finds the save failed, and asks', async () => {
    const p = puts({ status: 500, body: { error: 'apiserver down' } })
    const f = editRoutes(p.route)
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    act(() => props().onDeleteNodes?.(['b']))
    await user.click(screen.getByRole('button', { name: 'Back to pipelines' }))
    const dialog = await screen.findByRole('dialog', { name: 'Leave without saving?' })
    expect(within(dialog).getByText('The last changes to this pipeline were not saved: apiserver down')).toBeInTheDocument()
    expect(location()).toBe('/projects/p/dev/pipelines/etl')
    expect(f.callsTo(PUT)).toHaveLength(1)

    await user.click(within(dialog).getByRole('button', { name: 'Stay' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    expect(location()).toBe('/projects/p/dev/pipelines/etl')
    // The edit is still there.
    expect(screen.queryByTestId('step-b')).not.toBeInTheDocument()
    expect(screen.getByTestId('step-a')).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'Back to pipelines' }))
    await user.click(within(await screen.findByRole('dialog', { name: 'Leave without saving?' })).getByRole('button', { name: 'Leave' }))
    await waitFor(() => expect(location()).toBe('/projects/p/dev?tab=pipelines'))
  })

  it('forgets the leave question when the route moves to another pipeline', async () => {
    const p = puts({ status: 500, body: { error: 'apiserver down' } })
    editRoutes(p.route, editSpec, { 'GET /api/envs/p/dev/pipelines/other': { body: pipelineGet({}, { nodes: [{ id: 'o', image: 'reg.test/o:1' }] }) } })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    act(() => props().onDeleteNodes?.(['b']))
    await user.click(screen.getByRole('button', { name: 'Back to pipelines' }))
    await screen.findByRole('dialog', { name: 'Leave without saving?' })
    navigateTo('/projects/p/dev/pipelines/other')
    await screen.findByTestId('step-o')
    await new Promise((r) => setTimeout(r, 50))
    expect(screen.queryByRole('dialog', { name: 'Leave without saving?' })).not.toBeInTheDocument()
  })

  it('does not leave the pipeline the route moved to when Back’s save answers late', async () => {
    const p = puts('hold')
    editRoutes(p.route, editSpec, { 'GET /api/envs/p/dev/pipelines/other': { body: pipelineGet({}, { nodes: [{ id: 'o', image: 'reg.test/o:1' }] }) } })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    act(() => props().onDeleteNodes?.(['b']))
    await user.click(screen.getByRole('button', { name: 'Back to pipelines' }))
    navigateTo('/projects/p/dev/pipelines/other')
    await screen.findByTestId('step-o')
    act(() => p.release(ok(3)))
    await new Promise((r) => setTimeout(r, 50))
    expect(location()).toBe('/projects/p/dev/pipelines/other')
    expect(screen.queryByRole('dialog', { name: 'Leave without saving?' })).not.toBeInTheDocument()
  })

  it('on a route change to another pipeline drops the panel and dialog, saving the old pipeline only to its own URL', async () => {
    const p = puts(ok(3))
    const f = editRoutes(p.route, editSpec, {
      'GET /api/envs/p/dev/pipelines/other': { body: pipelineGet({}, { nodes: [{ id: 'o', image: 'reg.test/o:1' }] }) },
      'PUT /api/envs/p/dev/bundle/pipeline/other': ok(9),
    })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    fireEvent.click(await screen.findByTestId('step-a'))
    await screen.findByRole('complementary', { name: 'Node a' })
    act(() => props().onMove?.({ a: { x: 10, y: 10 } }))
    await user.click(screen.getByRole('button', { name: 'More actions' }))
    await user.click(within(await screen.findByRole('menu')).getByRole('menuitem', { name: 'Pipeline settings' }))
    await screen.findByRole('dialog', { name: 'Pipeline settings' })
    navigateTo('/projects/p/dev/pipelines/other')
    await screen.findByTestId('step-o')
    expect(screen.queryByRole('complementary', { name: 'Node a' })).not.toBeInTheDocument()
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    await saved(f, 1)
    expect(p.last().metadata.name).toBe('etl')
    await new Promise((r) => setTimeout(r, 900))
    expect(f.callsTo(PUT)).toHaveLength(1)
    expect(f.callsTo('PUT /api/envs/p/dev/bundle/pipeline/other')).toHaveLength(0)
  })

  it('leaves without asking when there is nothing that can be saved', async () => {
    routes({ 'GET /api/envs/p/dev/pipelines/fresh': { status: 404, body: { error: 'no pipeline fresh' } } })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/fresh?new=1')
    await screen.findByText('Add the first node')
    await user.click(screen.getByRole('button', { name: 'Back to pipelines' }))
    await waitFor(() => expect(location()).toBe('/projects/p/dev?tab=pipelines'))
    expect(screen.queryByRole('dialog', { name: 'Leave without saving?' })).not.toBeInTheDocument()
  })

  it('starts no run when the save before it fails', async () => {
    const flush = vi.spyOn(Editor.prototype, 'flush').mockResolvedValue(false)
    const f = editRoutes(puts(ok(3)).route)
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    await user.click(screen.getByRole('button', { name: 'Run' }))
    expect(flush).toHaveBeenCalledTimes(1)
    await new Promise((r) => setTimeout(r, 50))
    expect(screen.queryByRole('dialog', { name: 'Run etl' })).not.toBeInTheDocument()
    expect(f.callsTo('POST /api/envs/p/dev/runs')).toHaveLength(0)
  })

  it('deletes nothing when the key goes to a button or a list', async () => {
    const p = puts(ok(3))
    const f = editRoutes(p.route)
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    fireEvent.click(screen.getByTestId('step-b'))
    fireEvent.keyDown(screen.getByRole('button', { name: 'Auto layout' }), { key: 'Delete' })
    const list = document.createElement('div')
    list.setAttribute('role', 'listbox')
    list.tabIndex = 0
    document.body.append(list)
    fireEvent.keyDown(list, { key: 'Backspace' })
    list.remove()
    const editable = document.createElement('div')
    editable.setAttribute('contenteditable', 'plaintext-only')
    document.body.append(editable)
    fireEvent.keyDown(editable, { key: 'Delete' })
    editable.remove()
    await new Promise((r) => setTimeout(r, 900))
    expect(screen.getByTestId('step-b')).toBeInTheDocument()
    expect(f.callsTo(PUT)).toHaveLength(0)
  })

  it('undoes from a button, but not from a list', async () => {
    const undo = vi.spyOn(Editor.prototype, 'undo')
    editRoutes(puts(ok(3)).route)
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    fireEvent.keyDown(screen.getByRole('button', { name: 'Auto layout' }), { key: 'z', ctrlKey: true })
    expect(undo).toHaveBeenCalledTimes(1)
    const list = document.createElement('div')
    list.setAttribute('role', 'listbox')
    document.body.append(list)
    fireEvent.keyDown(list, { key: 'z', ctrlKey: true })
    list.remove()
    expect(undo).toHaveBeenCalledTimes(1)
  })

  it('adds a custom image with the reference typed in the palette, its id from the image name', async () => {
    const p = puts(ok(3))
    const f = editRoutes(p.route)
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    await user.click(screen.getByRole('button', { name: 'Add node' }))
    const palette = await screen.findByRole('dialog', { name: 'Add a node' })
    await user.click(within(palette).getByRole('option', { name: /Custom image/ }))
    await user.type(within(palette).getByLabelText('Image reference'), '  ghcr.io/acme/shape:2.0@sha256:abc  {Enter}')
    expect(await screen.findByTestId('step-shape')).toBeInTheDocument()
    await saved(f, 1)
    expect(p.last().spec.nodes.at(-1)).toEqual({ id: 'shape', image: 'ghcr.io/acme/shape:2.0@sha256:abc' })
  })
})

describe('the config panel on the page', () => {
  it('keeps every card in place when a rename changes the graph of a pipeline without a layout', async () => {
    const p = puts(ok(3))
    const f = routes({ [PUT]: p.route })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    fireEvent.click(await screen.findByTestId('step-fetch'))
    const before = Object.fromEntries(props().nodes.map((n) => [n.id, n.position]))
    const panel = await screen.findByRole('complementary', { name: 'Node fetch' })
    const name = within(panel).getByRole('textbox', { name: 'Node name' })
    await user.clear(name)
    await user.type(name, 'feed{Enter}')
    await saved(f, 1)
    const round = (q: { x: number; y: number }) => ({ x: Math.round(q.x), y: Math.round(q.y) })
    expect(layoutOf(p.last())).toEqual({ feed: round(before.fetch), shape: round(before.shape), store: round(before.store) })
  })

  it('follows an undone rename with the selection, so the panel stays open', async () => {
    routes({ [PUT]: puts(ok(3)).route })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    fireEvent.click(await screen.findByTestId('step-fetch'))
    const name = within(await screen.findByRole('complementary', { name: 'Node fetch' })).getByRole('textbox', { name: 'Node name' })
    await user.clear(name)
    await user.type(name, 'feed{Enter}')
    expect(await screen.findByRole('complementary', { name: 'Node feed' })).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Undo' }))
    expect(await screen.findByRole('complementary', { name: 'Node fetch' })).toBeInTheDocument()
    expect(screen.queryByRole('complementary', { name: 'Node feed' })).toBeNull()
  })
})

describe('a pipeline stored without nodes', () => {
  it.each([
    ['spec: {}', {}],
    ['spec: {nodes: null}', { nodes: null }],
  ])('draws the empty canvas for %s', async (_, s) => {
    routes({ 'GET /api/envs/p/dev/pipelines/etl': { body: pipelineGet({}, s as unknown as PipelineSpec) } })
    renderApp('/projects/p/dev/pipelines/etl')
    expect(await screen.findByText('Add the first node')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Run' })).toBeDisabled()
    // Renders again (the palette opens) without looping.
    await userEvent.setup().click(screen.getByRole('button', { name: 'Choose a rill or image' }))
    expect(await screen.findByRole('dialog', { name: 'Add a node' })).toBeInTheDocument()
    expect(screen.getByText('Add the first node')).toBeInTheDocument()
  })
})

describe('a stored pipeline whose last node is deleted', () => {
  const NOT_SAVED_EMPTY = 'Not saved: a pipeline needs at least one node. The stored pipeline keeps its nodes.'
  const one: PipelineSpec = { nodes: [{ id: 'a', image: 'reg.test/a:1' }] }

  async function emptied() {
    const p = puts(ok(3))
    const f = editRoutes(p.route, one)
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    act(() => props().onDeleteNodes?.(['a']))
    await screen.findByText('Add the first node')
    return f
  }

  it('says in the top bar that nothing is saved and the stored pipeline keeps its nodes', async () => {
    const f = await emptied()
    expect(within(screen.getByRole('status', { name: 'Save status' })).getByText(NOT_SAVED_EMPTY)).toBeInTheDocument()
    await new Promise((r) => setTimeout(r, 900))
    expect(f.callsTo(PUT)).toHaveLength(0)
  })

  it('disables Run and Download as YAML with a reason', async () => {
    await emptied()
    const user = userEvent.setup()
    expect(screen.getByRole('button', { name: 'Run' })).toBeDisabled()
    expect(screen.getByRole('button', { name: 'Run' })).toHaveAccessibleDescription('Add a node to save.')
    await user.click(screen.getByRole('button', { name: 'More actions' }))
    const item = within(await screen.findByRole('menu')).getByRole('menuitem', { name: /Download as YAML/ })
    expect(item).toHaveAttribute('aria-disabled', 'true')
    expect(item).toHaveTextContent('Add a node first: a pipeline without nodes is not saved.')
  })

  it('asks on Back, saying the stored pipeline keeps its nodes; Leave leaves with no toast after', async () => {
    const f = await emptied()
    const user = userEvent.setup()
    await user.click(screen.getByRole('button', { name: 'Back to pipelines' }))
    const dialog = await screen.findByRole('dialog', { name: 'Leave without saving?' })
    expect(
      within(dialog).getByText('A pipeline needs at least one node, so this change was not saved; the stored pipeline keeps its nodes. To remove the pipeline, use Delete pipeline.'),
    ).toBeInTheDocument()
    expect(location()).toBe('/projects/p/dev/pipelines/etl')
    await user.click(within(dialog).getByRole('button', { name: 'Leave' }))
    await waitFor(() => expect(location()).toBe('/projects/p/dev?tab=pipelines'))
    await new Promise((r) => setTimeout(r, 50))
    expect(screen.queryByText(/the last changes were not saved/)).not.toBeInTheDocument()
    expect(f.callsTo(PUT)).toHaveLength(0)
  })
})

describe('the More menu', () => {
  const twoEnvs: ProjectSummary[] = [
    { name: 'p', environments: [projects[0].environments[0], { name: 'prod', namespace: 'p-prod', phase: 'Ready', message: '', appliedRevision: 1 }] },
  ]
  const DELETE = 'DELETE /api/envs/p/dev/bundle/pipeline/etl'

  async function openMenu(user: ReturnType<typeof userEvent.setup>) {
    await user.click(screen.getByRole('button', { name: 'More actions' }))
    return screen.findByRole('menu')
  }

  it('offers settings, copy, download and delete, in that order', async () => {
    routes()
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-fetch')
    const menu = await openMenu(user)
    expect(within(menu).getAllByRole('menuitem').map((i) => i.textContent)).toEqual(['Pipeline settings', 'Copy to environment…', 'Download as YAML', 'Delete pipeline'])
  })

  it('applies pipeline settings as one saved change, one undo step', async () => {
    const p = puts(ok(3), ok(4))
    const f = editRoutes(p.route)
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    await user.click(within(await openMenu(user)).getByRole('menuitem', { name: 'Pipeline settings' }))
    const dialog = await screen.findByRole('dialog', { name: 'Pipeline settings' })
    await user.click(within(dialog).getByRole('tab', { name: 'Retention' }))
    await user.type(within(dialog).getByLabelText('Keep after end'), '24h')
    await user.click(within(dialog).getByRole('tab', { name: 'Labels' }))
    await user.click(within(dialog).getByRole('button', { name: 'Add label' }))
    await user.type(within(dialog).getByLabelText('Label key 1'), 'team')
    await user.type(within(dialog).getByLabelText('Label value 1'), 'data')
    await user.click(within(dialog).getByRole('button', { name: 'Apply' }))
    await saved(f, 1)
    expect(p.last().spec.retention).toEqual({ afterEnd: '24h' })
    expect(p.last().metadata.labels).toEqual({ team: 'data' })
    await user.click(screen.getByRole('button', { name: 'Undo' }))
    await saved(f, 2)
    expect(p.last().spec).not.toHaveProperty('retention')
    expect(p.last().metadata).not.toHaveProperty('labels')
    expect(screen.getByRole('button', { name: 'Undo' })).toBeDisabled()
  })

  it('downloads the pipeline as <name>.pipeline.yaml', async () => {
    routes()
    const blobs: Blob[] = []
    Object.assign(URL, {
      createObjectURL: (b: Blob) => {
        blobs.push(b)
        return 'blob:x'
      },
    })
    const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {})
    onTestFinished(() => {
      Reflect.deleteProperty(URL, 'createObjectURL')
    })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-fetch')
    await user.click(within(await openMenu(user)).getByRole('menuitem', { name: 'Download as YAML' }))
    expect(click).toHaveBeenCalledTimes(1)
    expect((click.mock.contexts[0] as HTMLAnchorElement).download).toBe('etl.pipeline.yaml')
    expect(blobs).toHaveLength(1)
  })

  it('saves first, then copies the saved pipeline to another environment', async () => {
    const p = puts(ok(3))
    const order: string[] = []
    const f = editRoutes(p.route, editSpec, {
      'GET /api/projects': { body: twoEnvs },
      'GET /api/envs/p/prod/pipelines/etl': () => {
        order.push('get prod')
        return { status: 404, body: { error: 'no pipeline etl' } }
      },
      'PUT /api/envs/p/prod/bundle/pipeline/etl': () => {
        order.push('put prod')
        return { body: { revision: 1, applied: true, message: '', valid: true, validMessage: '' } }
      },
    })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    act(() => props().onDeleteNodes?.(['b']))
    await user.click(within(await openMenu(user)).getByRole('menuitem', { name: /Copy to environment/ }))
    const dialog = await screen.findByRole('dialog', { name: 'Copy to environment' })
    await within(dialog).findByRole('combobox', { name: 'Target environment' })
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    expect(await within(dialog).findByText('Copied to prod and applied.')).toBeInTheDocument()
    // The pending edit was saved at once, before the target was read.
    expect(f.callsTo(PUT)).toHaveLength(1)
    expect(order).toEqual(['get prod', 'put prod'])
    const copied = JSON.parse(f.callsTo('PUT /api/envs/p/prod/bundle/pipeline/etl')[0].body!) as PipelineObject
    expect(copied.spec.nodes.map((n) => n.id)).toEqual(['a', 'j', 'par'])
    expect(copied.spec).toEqual(p.last().spec)
    expect(copied.metadata).toEqual(p.last().metadata)
  })

  it('copies nothing when the save before it fails', async () => {
    const p = puts({ status: 500, body: { error: 'apiserver down' } })
    const f = editRoutes(p.route, editSpec, { 'GET /api/projects': { body: twoEnvs } })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    act(() => props().onDeleteNodes?.(['b']))
    await user.click(within(await openMenu(user)).getByRole('menuitem', { name: /Copy to environment/ }))
    const dialog = await screen.findByRole('dialog', { name: 'Copy to environment' })
    await within(dialog).findByRole('combobox', { name: 'Target environment' })
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    expect(await within(dialog).findByText(/Not copied: the latest changes to this pipeline could not be saved/)).toBeInTheDocument()
    expect(f.callsTo('GET /api/envs/p/prod/pipelines/etl')).toHaveLength(0)
    expect(f.callsTo('PUT /api/envs/p/prod/bundle/pipeline/etl')).toHaveLength(0)
  })

  it('cannot copy an invalid pipeline, and says why', async () => {
    routes({ 'GET /api/envs/p/dev/pipelines/etl': { body: pipelineGet({ valid: false, message: 'node "shape": no image' }) } })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-fetch')
    const item = within(await openMenu(user)).getByRole('menuitem', { name: /Copy to environment/ })
    expect(item).toHaveAttribute('aria-disabled', 'true')
    expect(item).toHaveTextContent('The pipeline is not valid; fix it before copying.')
  })

  it('cannot copy a new pipeline before it is saved', async () => {
    routes({ 'GET /api/envs/p/dev/pipelines/fresh': { status: 404, body: { error: 'no pipeline fresh' } } })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/fresh?new=1')
    await screen.findByText('Add the first node')
    const item = within(await openMenu(user)).getByRole('menuitem', { name: /Copy to environment/ })
    expect(item).toHaveAttribute('aria-disabled', 'true')
  })

  // fakeClock fakes the timers, still moving with real time so that
  // waitFor and the mocks work, and gives a user that knows of them;
  // pastDebounce then jumps past any save debounce at once.
  function fakeClock() {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    onTestFinished(() => {
      vi.useRealTimers()
    })
    return userEvent.setup({ advanceTimers: vi.advanceTimersByTime })
  }
  const pastDebounce = () => act(() => vi.advanceTimersByTimeAsync(SAVE_DEBOUNCE_MS * 3))

  it('deletes after the confirm, dropping the pending save, and goes back to the list', async () => {
    const p = puts(ok(3))
    const f = editRoutes(p.route, editSpec, { [DELETE]: { body: { revision: 5, applied: true, message: '', valid: null, validMessage: '' } } })
    const user = fakeClock()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    act(() => props().onDeleteNodes?.(['b']))
    await user.click(within(await openMenu(user)).getByRole('menuitem', { name: 'Delete pipeline' }))
    const dialog = await screen.findByRole('dialog', { name: 'Delete pipeline "etl"?' })
    await user.click(within(dialog).getByRole('button', { name: 'Delete' }))
    await waitFor(() => expect(location()).toBe('/projects/p/dev?tab=pipelines'))
    expect(f.callsTo(DELETE)).toHaveLength(1)
    expect(await screen.findByText('Pipeline "etl" deleted in dev.')).toBeInTheDocument()
    await pastDebounce()
    expect(f.callsTo(PUT)).toHaveLength(0)
  })

  it('sends the delete only after the save in flight has answered', async () => {
    const p = puts('hold')
    const f = editRoutes(p.route, editSpec, { [DELETE]: { body: { revision: 5, applied: true, message: '', valid: null, validMessage: '' } } })
    const user = fakeClock()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    act(() => props().onDeleteNodes?.(['b']))
    await saved(f, 1)
    act(() => props().onDeleteNodes?.(['j']))
    await user.click(within(await openMenu(user)).getByRole('menuitem', { name: 'Delete pipeline' }))
    await user.click(within(await screen.findByRole('dialog', { name: 'Delete pipeline "etl"?' })).getByRole('button', { name: 'Delete' }))
    await pastDebounce()
    expect(f.callsTo(DELETE)).toHaveLength(0)
    p.release(ok(3))
    await waitFor(() => expect(f.callsTo(DELETE)).toHaveLength(1))
    await waitFor(() => expect(location()).toBe('/projects/p/dev?tab=pipelines'))
    await pastDebounce()
    expect(f.callsTo(PUT)).toHaveLength(1)
  })

  it('goes back to the list with the error when the delete fails, writing nothing again', async () => {
    const p = puts(ok(3))
    const f = editRoutes(p.route, editSpec, { [DELETE]: { status: 500, body: { error: 'apiserver down' } } })
    const user = fakeClock()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    act(() => props().onDeleteNodes?.(['b']))
    await user.click(within(await openMenu(user)).getByRole('menuitem', { name: 'Delete pipeline' }))
    await user.click(within(await screen.findByRole('dialog', { name: 'Delete pipeline "etl"?' })).getByRole('button', { name: 'Delete' }))
    await waitFor(() => expect(location()).toBe('/projects/p/dev?tab=pipelines'))
    expect(await screen.findByText('Pipeline "etl" may not have been deleted in dev.')).toBeInTheDocument()
    expect(screen.getByText('apiserver down')).toBeInTheDocument()
    await pastDebounce()
    expect(f.callsTo(PUT)).toHaveLength(0)
  })

  it('stays and saves again when the server refuses the delete', async () => {
    const p = puts(ok(3))
    const f = editRoutes(p.route, editSpec, { [DELETE]: { status: 403, body: { error: 'reader role cannot write the bundle' } } })
    const user = fakeClock()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    act(() => props().onDeleteNodes?.(['b']))
    await user.click(within(await openMenu(user)).getByRole('menuitem', { name: 'Delete pipeline' }))
    await user.click(within(await screen.findByRole('dialog', { name: 'Delete pipeline "etl"?' })).getByRole('button', { name: 'Delete' }))
    expect(await screen.findByText('Pipeline "etl" was not deleted in dev.')).toBeInTheDocument()
    expect(screen.getByText('reader role cannot write the bundle')).toBeInTheDocument()
    expect(location()).toBe('/projects/p/dev/pipelines/etl')
    expect(f.callsTo(DELETE)).toHaveLength(1)
    // The edit made before the delete is saved now.
    await pastDebounce()
    await saved(f, 1)
    expect(p.last().spec.nodes.map((n) => n.id)).toEqual(['a', 'j', 'par'])
  })

  it('deletes only if the pipeline is still the one the editor last saved', async () => {
    const p = puts(ok(3))
    const f = editRoutes(p.route, editSpec, { [DELETE]: { body: { revision: 5, applied: true, message: '', valid: null, validMessage: '' } } })
    const user = fakeClock()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    act(() => props().onDeleteNodes?.(['b']))
    await pastDebounce()
    await saved(f, 1)
    await user.click(within(await openMenu(user)).getByRole('menuitem', { name: 'Delete pipeline' }))
    await user.click(within(await screen.findByRole('dialog', { name: 'Delete pipeline "etl"?' })).getByRole('button', { name: 'Delete' }))
    await waitFor(() => expect(f.callsTo(DELETE)).toHaveLength(1))
    expect(f.callsTo(DELETE)[0].headers.get('If-Match')).toBe(`"${objRev(3)}"`)
    expect(f.callsTo(DELETE)[0].headers.get('If-None-Match')).toBeNull()
  })

  it('deletes nothing when the pipeline was changed elsewhere: says so, stays and reads it again', async () => {
    const reads: MockAnswer[] = [
      { body: pipelineGet({}, editSpec) },
      { body: pipelineGet({ revision: 4, objectRevision: objRev(4) }, { nodes: [{ id: 'new', image: 'reg.test/new:1' }] }) },
    ]
    let n = 0
    const msg = 'Pipeline etl was changed since it was read'
    const f = editRoutes(puts(ok(3)).route, editSpec, {
      'GET /api/envs/p/dev/pipelines/etl': () => reads[Math.min(n++, reads.length - 1)],
      [DELETE]: { status: 412, body: { error: msg, message: msg, objectRevision: objRev(4) } },
    })
    const user = fakeClock()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    await user.click(within(await openMenu(user)).getByRole('menuitem', { name: 'Delete pipeline' }))
    await user.click(within(await screen.findByRole('dialog', { name: 'Delete pipeline "etl"?' })).getByRole('button', { name: 'Delete' }))
    expect(await screen.findByText('Pipeline "etl" in dev was changed elsewhere; not deleted')).toBeInTheDocument()
    expect(f.callsTo(DELETE)).toHaveLength(1)
    expect(f.callsTo(DELETE)[0].headers.get('If-Match')).toBe(`"${objRev(2)}"`)
    expect(location()).toBe('/projects/p/dev/pipelines/etl')
    // Read again: the stored pipeline replaces the clean document.
    expect(await screen.findByTestId('step-new')).toBeInTheDocument()
    await pastDebounce()
    expect(f.callsTo(PUT)).toHaveLength(0)
  })

  it('stays on the pipeline the route moved to when a delete answers late', async () => {
    let answer: (a: MockAnswer) => void = () => {}
    const f = editRoutes(puts(ok(3)).route, editSpec, {
      [DELETE]: () => new Promise<MockAnswer>((r) => (answer = r)),
      'GET /api/envs/p/dev/pipelines/other': { body: pipelineGet({}, { nodes: [{ id: 'o', image: 'reg.test/o:1' }] }) },
    })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-a')
    await user.click(within(await openMenu(user)).getByRole('menuitem', { name: 'Delete pipeline' }))
    await user.click(within(await screen.findByRole('dialog', { name: 'Delete pipeline "etl"?' })).getByRole('button', { name: 'Delete' }))
    await waitFor(() => expect(f.callsTo(DELETE)).toHaveLength(1))
    navigateTo('/projects/p/dev/pipelines/other')
    await screen.findByTestId('step-o')
    act(() => answer({ body: { revision: 5, applied: true, message: '', valid: null, validMessage: '' } }))
    expect(await screen.findByText('Pipeline "etl" deleted in dev.')).toBeInTheDocument()
    await new Promise((r) => setTimeout(r, 50))
    expect(location()).toBe('/projects/p/dev/pipelines/other')
  })

  it('cannot delete a new pipeline that was never saved', async () => {
    routes({ 'GET /api/envs/p/dev/pipelines/fresh': { status: 404, body: { error: 'no pipeline fresh' } } })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/fresh?new=1')
    await screen.findByText('Add the first node')
    const item = within(await openMenu(user)).getByRole('menuitem', { name: /Delete pipeline/ })
    expect(item).toHaveAttribute('aria-disabled', 'true')
    expect(item).toHaveTextContent('The pipeline is not saved yet: there is nothing to delete.')
  })

  it('can delete a new pipeline once a write of it landed, applied or not', async () => {
    const NEW_PUT = 'PUT /api/envs/p/dev/bundle/pipeline/fresh'
    const f = routes({
      'GET /api/envs/p/dev/pipelines/fresh': { status: 404, body: { error: 'no pipeline fresh' } },
      [NEW_PUT]: { body: { revision: 7, applied: false, message: 'applier is busy', valid: null, validMessage: '' } },
    })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/fresh?new=1')
    await user.click(await screen.findByRole('button', { name: 'Choose a rill or image' }))
    await user.click(await within(await screen.findByRole('dialog', { name: 'Add a node' })).findByRole('option', { name: /HTTP fetch/ }))
    await waitFor(() => expect(f.callsTo(NEW_PUT)).toHaveLength(1), { timeout: 3000 })
    await screen.findByText('applier is busy')
    // Not applied: the route keeps ?new=1, but the write is in the bundle.
    expect(location()).toBe('/projects/p/dev/pipelines/fresh?new=1')
    const item = within(await openMenu(user)).getByRole('menuitem', { name: /Delete pipeline/ })
    expect(item).not.toHaveAttribute('aria-disabled')
  })

  it('says so and downloads nothing when the YAML cannot be written', async () => {
    routes()
    yaml.fail = true
    const create = vi.fn(() => 'blob:x')
    Object.assign(URL, { createObjectURL: create })
    onTestFinished(() => {
      Reflect.deleteProperty(URL, 'createObjectURL')
    })
    const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {})
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl')
    await screen.findByTestId('step-fetch')
    await user.click(within(await openMenu(user)).getByRole('menuitem', { name: 'Download as YAML' }))
    expect(await screen.findByText('Could not write the YAML file.')).toBeInTheDocument()
    expect(create).not.toHaveBeenCalled()
    expect(click).not.toHaveBeenCalled()
  })

  it('can copy a new pipeline once a write of it landed, applied or not', async () => {
    const NEW_PUT = 'PUT /api/envs/p/dev/bundle/pipeline/fresh'
    const f = routes({
      'GET /api/envs/p/dev/pipelines/fresh': { status: 404, body: { error: 'no pipeline fresh' } },
      [NEW_PUT]: { body: { revision: 7, applied: false, message: 'applier is busy', valid: null, validMessage: '' } },
    })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/fresh?new=1')
    await user.click(await screen.findByRole('button', { name: 'Choose a rill or image' }))
    await user.click(await within(await screen.findByRole('dialog', { name: 'Add a node' })).findByRole('option', { name: /HTTP fetch/ }))
    expect(within(await openMenu(user)).getByRole('menuitem', { name: /Copy to environment/ })).toHaveAttribute('aria-disabled', 'true')
    await user.keyboard('{Escape}')
    await waitFor(() => expect(f.callsTo(NEW_PUT)).toHaveLength(1), { timeout: 3000 })
    await screen.findByText('applier is busy')
    expect(location()).toBe('/projects/p/dev/pipelines/fresh?new=1')
    expect(within(await openMenu(user)).getByRole('menuitem', { name: /Copy to environment/ })).not.toHaveAttribute('aria-disabled')
  })
})
