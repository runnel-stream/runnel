import { act, cleanup, fireEvent, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { createElement, type ComponentProps } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Canvas as CanvasType } from '../components/canvas/Canvas'
import { formatBytes, formatRate } from '../lib/format'
import type { LiveProgress, PipelineGet, PipelineSpec, ProjectSummary, RillDetail, RunDetail, RunsPage } from '../lib/types'
import { fakeStream } from '../test/fakeStream'
import { location, renderApp } from '../test/render'
import { FakeEventSource, mockFetch, type Route } from '../test/server'

// jsdom lays out no handles, so React Flow draws no edges: the canvas is
// wrapped to keep the edges it is given.
const drawn = vi.hoisted(() => ({ edges: [] as { from: string; port: string; label?: string; animated?: boolean }[] }))
vi.mock('../components/canvas/Canvas', async (importOriginal) => {
  const mod = await importOriginal<typeof import('../components/canvas/Canvas')>()
  return {
    ...mod,
    Canvas: (props: ComponentProps<typeof CanvasType>) => {
      drawn.edges = props.edges
      return createElement(mod.Canvas, props)
    },
  }
})

const projects: ProjectSummary[] = [{ name: 'p', environments: [{ name: 'dev', namespace: 'p-dev', phase: 'Ready', message: '', appliedRevision: 1 }] }]

const spec: PipelineSpec = {
  params: {
    type: 'object',
    properties: {
      day: { type: 'string' },
      token: { type: 'string', 'x-sensitive': true },
      note: { type: 'string' },
    },
  },
  nodes: [
    { id: 'fetch', rill: 'http@1.2.0' },
    { id: 'shape', image: 'ghcr.io/acme/shape:2.0', input: {}, outputs: ['rows'], parallel: { maxReplicas: 4 } },
    { id: 'store', rill: 'gone@0.1.0' },
  ],
  edges: [
    { from: 'fetch', to: 'shape' },
    { from: 'shape', port: 'rows', to: 'store' },
  ],
}

function run(over: Partial<RunDetail> = {}): RunDetail {
  return {
    v: 1,
    uid: 'uid-1',
    name: 'etl-abc',
    namespace: 'p-dev',
    project: 'p',
    environment: 'dev',
    pipeline: 'etl',
    phase: 'running',
    summary: '',
    params: { day: '2026-12-13', token: '***', note: '***' },
    pipelineSpec: spec,
    startedBy: { via: 'console' },
    createdAt: '2026-12-14T09:59:58Z',
    startedAt: '2026-12-14T10:00:00Z',
    recordedAt: '2026-12-14T10:00:05Z',
    nodes: [
      { id: 'fetch', phase: 'succeeded', attempt: 1, restarts: 0, ports: [{ name: 'output', bytes: 2048 }], startedAt: '2026-12-14T10:00:00Z', endedAt: '2026-12-14T10:00:02Z' },
      { id: 'shape', phase: 'running', attempt: 1, restarts: 0, replicas: 2, startedAt: '2026-12-14T10:00:01Z' },
      { id: 'store', phase: 'pending', attempt: 0, restarts: 0 },
    ],
    final: false,
    full: true,
    bytes: 2048,
    live: true,
    ...over,
  }
}

const pipelineGet: PipelineGet = {
  object: {
    apiVersion: 'runnel.stream/v1alpha1',
    kind: 'Pipeline',
    metadata: { name: 'etl' },
    // The current pipeline differs from the run's: the canvas must not use it.
    spec: { params: spec.params, nodes: [{ id: 'other', image: 'x:1' }] },
  },
  valid: true,
  message: '',
  revision: 3,
  appliedRevision: 3,
}

const http: RillDetail = {
  name: 'http',
  registry: 'main',
  version: '1.2.0',
  image: 'reg.test/http@sha256:1',
  installed: '2026-12-01T00:00:00Z',
  descriptor: { name: 'http', version: '1.2.0', category: 'source', title: 'HTTP fetch' },
  usedBy: [],
}

const runsPage: RunsPage = {
  runs: [
    { uid: 'uid-1', name: 'etl-abc', project: 'p', environment: 'dev', pipeline: 'etl', phase: 'running', message: '', summary: '', startedBy: { via: 'console' }, createdAt: null, startedAt: '2026-12-14T10:00:00Z', endedAt: null, nodes: 3, nodesDone: 1, bytes: 0, live: true },
    { uid: 'uid-0', name: 'etl-old', project: 'p', environment: 'dev', pipeline: 'etl', phase: 'failed', message: 'boom', summary: '', startedBy: { via: 'queue', queue: 'q' }, createdAt: null, startedAt: '2026-12-13T10:00:00Z', endedAt: '2026-12-13T10:01:00Z', nodes: 3, nodesDone: 1, bytes: 0, live: false },
  ],
  next: '',
}

function routes(over: Record<string, Route> = {}) {
  return mockFetch({
    'GET /api/ping': { body: { version: 'v1' } },
    'GET /api/projects': { body: projects },
    'GET /api/envs/p/dev/runs/uid-1': { body: run() },
    'GET /api/envs/p/dev/pipelines/etl': { body: pipelineGet },
    'GET /api/rills/http/1.2.0': { body: http },
    'GET /api/rills/gone/0.1.0': { status: 404, body: { error: 'rill gone@0.1.0 is not installed' } },
    'GET /api/runs': { body: runsPage },
    ...over,
  })
}

// tick advances fake time by ms, letting promises settle between timers.
const tick = (ms: number) => act(() => vi.advanceTimersByTimeAsync(ms))

// stream is the newest EventSource on a URL ending in path.
function stream(path: string): FakeEventSource {
  const es = FakeEventSource.instances.filter((e) => new URL(e.url).pathname.endsWith(path)).at(-1)
  if (!es) throw new Error(`no EventSource on ${path}`)
  return es
}

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('run canvas', () => {
  it('draws the run’s own spec with each node’s status and bytes on edges', async () => {
    routes()
    renderApp('/projects/p/dev/pipelines/etl/runs/uid-1')
    const shape = await screen.findByTestId('step-shape')
    expect(within(shape).getByText('Running · 2/4 slots')).toBeInTheDocument()
    expect(within(screen.getByTestId('step-fetch')).getByText('Succeeded')).toBeInTheDocument()
    expect(within(screen.getByTestId('step-store')).getByText('Pending')).toBeInTheDocument()
    expect(screen.queryByTestId('step-other')).not.toBeInTheDocument()
    // Edge labels (bytes) are not drawn in jsdom, which lays out no
    // handles; runEdges' tests cover them.
    const header = screen.getByRole('region', { name: 'Run etl-abc' })
    expect(within(header).getByText('Running')).toBeInTheDocument()
    expect(within(header).getByText('1/3 nodes done')).toBeInTheDocument()
    expect(within(header).getByRole('link', { name: 'Back to pipeline' })).toHaveAttribute('href', '/projects/p/dev/pipelines/etl')
    expect(within(header).getByRole('button', { name: 'Stop' })).toBeInTheDocument()
    // Run mode edits nothing.
    expect(screen.queryByRole('button', { name: 'Add node' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Auto layout' })).not.toBeInTheDocument()
    expect(document.querySelector('.react-flow__handle.connectable')).toBeNull()
  })

  it('draws a history-only run of a deleted pipeline from its record', async () => {
    const f = routes({
      'GET /api/envs/p/dev/runs/uid-1': { body: run({ live: false, final: true, phase: 'succeeded', endedAt: '2026-12-14T10:01:00Z' }) },
      'GET /api/envs/p/dev/pipelines/etl': { status: 404, body: { error: 'no pipeline etl' } },
    })
    renderApp('/projects/p/dev/pipelines/etl/runs/uid-1')
    expect(await screen.findByTestId('step-fetch')).toBeInTheDocument()
    expect(screen.getByTestId('step-shape')).toBeInTheDocument()
    expect(screen.getByTestId('step-store')).toBeInTheDocument()
    const header = screen.getByRole('region', { name: 'Run etl-abc' })
    expect(within(header).queryByRole('link', { name: 'Back to pipeline' })).not.toBeInTheDocument()
    expect(within(header).queryByRole('button', { name: 'Run again' })).not.toBeInTheDocument()
    expect(within(header).queryByRole('button', { name: 'Stop' })).not.toBeInTheDocument()
    expect(screen.queryByText(/cannot be read/)).not.toBeInTheDocument()
    expect(f.callsTo('GET /api/envs/p/dev/pipelines/etl')).toHaveLength(1)
  })

  it('replaces a run’s name in the URL with its UID', async () => {
    const f = routes({ 'GET /api/envs/p/dev/runs/etl-abc': { body: run() } })
    renderApp('/projects/p/dev/pipelines/etl/runs/etl-abc')
    await screen.findByTestId('step-shape')
    await waitFor(() => expect(location()).toBe('/projects/p/dev/pipelines/etl/runs/uid-1'))
    // The answer under the name is kept under the UID: no second read.
    expect(f.callsTo('GET /api/envs/p/dev/runs/uid-1')).toHaveLength(0)
  })

  it('says when the run does not exist', async () => {
    routes({ 'GET /api/envs/p/dev/runs/uid-1': { status: 404, body: { error: 'no run uid-1 in environment dev' } } })
    renderApp('/projects/p/dev/pipelines/etl/runs/uid-1')
    expect(await screen.findByText('Run not found')).toBeInTheDocument()
  })

  it('shows an error state when the run cannot be read', async () => {
    routes({ 'GET /api/envs/p/dev/runs/uid-1': { status: 500, body: { error: 'apiserver down' } } })
    renderApp('/projects/p/dev/pipelines/etl/runs/uid-1')
    expect(await screen.findByText('This run cannot be read')).toBeInTheDocument()
    expect(screen.getByText('apiserver down')).toBeInTheDocument()
  })

  it('redirects /runs/:run to the run’s pipeline canvas', async () => {
    routes({ 'GET /api/envs/p/dev/runs/etl-abc': { body: run() } })
    renderApp('/projects/p/dev/runs/etl-abc')
    await screen.findByTestId('step-shape')
    expect(location()).toBe('/projects/p/dev/pipelines/etl/runs/uid-1')
  })

  it('asks before stopping, posts the stop and shows the answer’s message', async () => {
    const f = routes({ 'POST /api/envs/p/dev/runs/etl-abc/stop': { body: { name: 'etl-abc', phase: 'Running', stopped: true, message: 'stop requested; nodes are being drained' } } })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl/runs/uid-1')
    await user.click(await screen.findByRole('button', { name: 'Stop' }))
    const dialog = await screen.findByRole('dialog', { name: 'Stop this run?' })
    expect(f.callsTo('POST /api/envs/p/dev/runs/etl-abc/stop')).toHaveLength(0)
    await user.click(within(dialog).getByRole('button', { name: 'Stop run' }))
    expect(await screen.findByText('stop requested; nodes are being drained')).toBeInTheDocument()
    expect(f.callsTo('POST /api/envs/p/dev/runs/etl-abc/stop')).toHaveLength(1)
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
  })

  it('prefills Run again with the run’s params, leaving masked ones empty', async () => {
    routes()
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl/runs/uid-1')
    await user.click(await screen.findByRole('button', { name: 'Run again' }))
    const dialog = await screen.findByRole('dialog', { name: 'Run etl' })
    expect(await within(dialog).findByLabelText('day')).toHaveValue('2026-12-13')
    expect(within(dialog).getByLabelText(/token/)).toHaveValue('')
    // A masked value is empty even for a param not marked sensitive now.
    expect(within(dialog).getByLabelText('note')).toHaveValue('')
    expect(within(dialog).getByText(/Sensitive params are not copied/)).toBeInTheDocument()
  })

  it('keeps Back to pipeline when the pipeline read fails for another reason than 404', async () => {
    routes({ 'GET /api/envs/p/dev/pipelines/etl': { status: 500, body: { error: 'apiserver down' } } })
    renderApp('/projects/p/dev/pipelines/etl/runs/uid-1')
    await screen.findByTestId('step-shape')
    const header = screen.getByRole('region', { name: 'Run etl-abc' })
    expect(within(header).getByRole('link', { name: 'Back to pipeline' })).toBeInTheDocument()
    expect(within(header).queryByRole('button', { name: 'Run again' })).not.toBeInTheDocument()
  })

  it('says to type again a param that is sensitive now, though the run kept it plain', async () => {
    routes({ 'GET /api/envs/p/dev/runs/uid-1': { body: run({ params: { day: '2026-12-13', token: 'plain-then' } }) } })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl/runs/uid-1')
    await user.click(await screen.findByRole('button', { name: 'Run again' }))
    const dialog = await screen.findByRole('dialog', { name: 'Run etl' })
    expect(await within(dialog).findByLabelText(/token/)).toHaveValue('')
    expect(within(dialog).getByText(/Sensitive params are not copied/)).toBeInTheDocument()
  })

  it('starts empty and says to type again a param whose object holds a masked value', async () => {
    const params = { ...spec.params, properties: { day: { type: 'string' }, db: { type: 'object' } } }
    routes({
      'GET /api/envs/p/dev/runs/uid-1': { body: run({ params: { day: '2026-12-13', db: { host: 'h', password: '***' } }, pipelineSpec: { ...spec, params } }) },
      'GET /api/envs/p/dev/pipelines/etl': { body: { ...pipelineGet, object: { ...pipelineGet.object, spec: { ...pipelineGet.object.spec, params } } } },
    })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl/runs/uid-1')
    await user.click(await screen.findByRole('button', { name: 'Run again' }))
    const dialog = await screen.findByRole('dialog', { name: 'Run etl' })
    expect(await within(dialog).findByLabelText('day')).toHaveValue('2026-12-13')
    expect(within(dialog).queryByText(/password/)).not.toBeInTheDocument()
    expect(within(dialog).getByText(/Sensitive params are not copied/)).toBeInTheDocument()
  })

  it('says to type again a param masked inside an array when the pipeline has no params schema', async () => {
    routes({
      'GET /api/envs/p/dev/runs/uid-1': { body: run({ params: { day: '2026-12-13', hosts: [{ key: '***' }] }, pipelineSpec: { ...spec, params: undefined } }) },
      'GET /api/envs/p/dev/pipelines/etl': { body: { ...pipelineGet, object: { ...pipelineGet.object, spec: { ...pipelineGet.object.spec, params: undefined } } } },
    })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl/runs/uid-1')
    await user.click(await screen.findByRole('button', { name: 'Run again' }))
    const dialog = await screen.findByRole('dialog', { name: 'Run etl' })
    expect(await within(dialog).findByText(/Sensitive params are not copied/)).toBeInTheDocument()
    expect(within(dialog).queryByText(/hosts/)).not.toBeInTheDocument()
    expect(within(dialog).queryByText(/\*\*\*/)).not.toBeInTheDocument()
  })

  it('opens the node panel on select, its status under Metrics', async () => {
    routes({ 'GET /api/envs/p/dev/runs/uid-1/streams/fetch/output/bytes': fakeStream({ data: '{"a":1}\n', sealed: true }).route })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl/runs/uid-1')
    fireEvent.click(await screen.findByTestId('step-fetch'))
    const panel = await screen.findByRole('complementary', { name: 'Node fetch' })
    expect(within(panel).getByRole('tab', { name: /^Output/ })).toHaveAttribute('aria-selected', 'true')
    await user.click(within(panel).getByRole('tab', { name: 'Metrics' }))
    const facts = within(panel).getByRole('region', { name: 'Node status' })
    expect(within(facts).getByText('Succeeded')).toBeInTheDocument()
    expect(within(facts).getByText('output: 2.0 KB')).toBeInTheDocument()
  })

  it('lists the pipeline’s runs and switches to one on click', async () => {
    const f = routes({ 'GET /api/envs/p/dev/runs/uid-0': { body: run({ uid: 'uid-0', name: 'etl-old', phase: 'failed', final: true, live: false }) } })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl/runs/uid-1')
    const list = await screen.findByRole('list', { name: 'Runs of etl' })
    expect(f.callsTo('GET /api/runs')[0].url.searchParams.get('pipeline')).toBe('etl')
    expect(within(list).getByRole('button', { name: /etl-abc/ })).toHaveAttribute('aria-current', 'true')
    await user.click(within(list).getByRole('button', { name: /etl-old/ }))
    expect(location()).toBe('/projects/p/dev/pipelines/etl/runs/uid-0')
  })

  it('shows the timeline, and the selected node’s log in the Logs tab', async () => {
    routes({ 'GET /api/envs/p/dev/runs/uid-1/logs?node=fetch&attempt=1&after=0&limit=500': { body: { source: 'history', node: 'fetch', attempt: 1, slot: '0', lines: [{ seq: 1, ts: '2026-12-14T10:00:01Z', node: 'fetch', attempt: 1, slot: '0', msg: 'fetched 3 pages' }], next: 1 } } })
    const user = userEvent.setup()
    renderApp('/projects/p/dev/pipelines/etl/runs/uid-1')
    await screen.findByTestId('step-fetch')
    await user.click(screen.getByRole('tab', { name: 'Timeline' }))
    expect(screen.getByTestId('bar-attempt:fetch:-1:1')).toBeInTheDocument()
    await user.click(screen.getByRole('tab', { name: 'Logs' }))
    expect(screen.getByText('Select a node to see its log.')).toBeInTheDocument()
    fireEvent.click(screen.getByTestId('step-fetch'))
    // The node has ended: its log is read from the history.
    expect(await screen.findByText('fetched 3 pages')).toBeInTheDocument()
  })

  it('stops polling once the run has finished', async () => {
    vi.useFakeTimers()
    let phase = 'running'
    const f = routes({ 'GET /api/envs/p/dev/runs/uid-1': () => ({ body: run(phase === 'running' ? {} : { phase, final: true, live: false, endedAt: '2026-12-14T10:00:09Z' }) }) })
    renderApp('/projects/p/dev/pipelines/etl/runs/uid-1')
    await tick(0)
    await tick(0)
    const reads = () => f.callsTo('GET /api/envs/p/dev/runs/uid-1').length
    expect(reads()).toBe(1)
    await tick(3000)
    expect(reads()).toBe(2)
    phase = 'succeeded'
    await tick(3000)
    await tick(100)
    expect(reads()).toBe(3)
    expect(within(screen.getByRole('region', { name: 'Run etl-abc' })).getByText('Succeeded')).toBeInTheDocument()
    await tick(12_000)
    expect(reads()).toBe(3)
  })

  it('reads a live run again on its environment’s events', async () => {
    vi.useFakeTimers()
    let phase = 'running'
    const f = routes({ 'GET /api/envs/p/dev/runs/uid-1': () => ({ body: run(phase === 'running' ? {} : { phase, final: true, live: false }) }) })
    renderApp('/projects/p/dev/pipelines/etl/runs/uid-1')
    await tick(0)
    await tick(0)
    const reads = () => f.callsTo('GET /api/envs/p/dev/runs/uid-1').length
    expect(reads()).toBe(1)
    phase = 'failed'
    act(() => stream('/api/events').emit('env', { project: 'p', env: 'dev', view: null }))
    await tick(0)
    expect(reads()).toBe(2)
    expect(within(screen.getByRole('region', { name: 'Run etl-abc' })).getByText('Failed')).toBeInTheDocument()
  })

  it('shows a live run’s flow: what waits for a node and the rate on the edge, then reads the run again at its end', async () => {
    vi.useFakeTimers()
    // shape's record has the port, so the live counters land on it.
    const withRows = run({ nodes: run().nodes?.map((n) => (n.id === 'shape' ? { ...n, ports: [{ name: 'rows', bytes: 0 }] } : n)) })
    const f = routes({
      'GET /api/envs/p/dev/runs/uid-1': { body: withRows },
      'GET /api/envs/p/dev/runs/uid-1/streams/shape/rows/bytes': fakeStream({ data: '', sealed: false }).route,
    })
    renderApp('/projects/p/dev/pipelines/etl/runs/uid-1')
    await tick(0)
    await tick(0)
    const live = stream('/api/envs/p/dev/runs/uid-1/live')
    const at = (rows: number): LiveProgress => ({
      at: Date.now(),
      nodes: {
        shape: { inputBytes: 2048, ports: { rows: { durable: rows, released: rows / 4, sealed: false } } },
        store: { inputBytes: 0, lagBytes: 4096, ports: {} },
      },
    })
    act(() => live.open())
    act(() => live.emit('progress', at(0)))
    await tick(1000)
    act(() => live.emit('progress', at(340000)))
    await tick(0)
    expect(within(screen.getByTestId('step-store')).getByText(`Pending · ${formatBytes(4096)} waiting`)).toBeInTheDocument()
    const rows = () => drawn.edges.find((e) => e.from === 'shape' && e.port === 'rows')
    expect(rows()).toMatchObject({ label: `${formatBytes(340000)} · ${formatRate(340000)}`, animated: true })
    expect(screen.getByTestId('step-shape').querySelector('.animate-pulse')).not.toBeNull()
    // No event for longer than the window: the edge and the node rest.
    await tick(3100)
    expect(rows()).toMatchObject({ label: formatBytes(340000), animated: false })
    expect(screen.getByTestId('step-shape').querySelector('.animate-pulse')).toBeNull()
    // The edge drew durable; the Output badge shows released.
    fireEvent.click(screen.getByTestId('step-shape'))
    await tick(0)
    const output = within(screen.getByRole('complementary', { name: 'Node shape' })).getByRole('tab', { name: /^Output/ })
    expect(within(output).getByText(formatBytes(85000))).toBeInTheDocument()
    expect(within(output).queryByText(formatBytes(340000))).toBeNull()
    const reads = () => f.callsTo('GET /api/envs/p/dev/runs/uid-1').length
    const before = reads()
    act(() => live.send('end', '{}'))
    await tick(0)
    expect(reads()).toBe(before + 1)
  })
})
