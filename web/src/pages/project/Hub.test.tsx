import { cleanup, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { keys } from '../../lib/queries'
import type { EnvSummary, EnvView, PipelineGet, ProjectSummary, RunRow, RunStats } from '../../lib/types'
import { location, navigateTo, renderApp } from '../../test/render'
import { FakeEventSource, mockFetch, type Route } from '../../test/server'

const dev: EnvSummary = { name: 'dev', namespace: 'p-dev', phase: 'Ready', message: '', appliedRevision: 3, nodeClass: 'small' }

const project = (envs: EnvSummary[] = [dev]): ProjectSummary[] => [{ name: 'p', environments: envs }]

const view = (over: Partial<EnvView> = {}): EnvView => ({
  namespace: 'p-dev',
  phase: 'Ready',
  bundle: {
    revision: 4,
    appliedRevision: 3,
    objects: [],
    conditions: [{ type: 'Applied', status: 'False', reason: 'Applying', message: 'revision 4 is being applied' }],
  },
  pipelines: [
    { name: 'etl', valid: true, message: '', nodes: [{ id: 'a', image: 'x' }, { id: 'b', image: 'y' }], edges: [] },
    { name: 'broken', valid: false, message: 'node b reads port out of a, which has none', nodes: [{ id: 'b', image: 'y' }], edges: [] },
  ],
  queues: [
    {
      name: 'jobs',
      pipeline: 'etl',
      status: { ready: true, message: '', waiting: 4, retrying: 1, running: 2, done: 30, failed: 3, oldestWaitingSeconds: 125 },
    },
  ],
  runs: [
    { uid: 'u1', name: 'etl-100', pipeline: 'etl', phase: 'Succeeded', start: '2026-12-14T10:00:00Z', completion: '', message: '', nodes: [], live: false },
  ],
  ...over,
})

const row: RunRow = {
  uid: 'u1',
  name: 'etl-100',
  project: 'p',
  environment: 'dev',
  pipeline: 'etl',
  phase: 'succeeded',
  message: '',
  summary: '',
  startedBy: { via: 'console' },
  createdAt: null,
  startedAt: '2026-12-14T10:00:00Z',
  endedAt: '2026-12-14T10:01:00Z',
  nodes: 2,
  nodesDone: 2,
  bytes: 0,
  live: false,
}

const stats: RunStats = { running: 1, pending: 0, succeeded: 7, failed: 2, cancelled: 0, last24h: 9, last7d: 9, perDay: [] }

const pipelineGet = (over: Partial<PipelineGet> = {}): PipelineGet => ({
  object: {
    apiVersion: 'runnel.dev/v1alpha1',
    kind: 'Pipeline',
    metadata: { name: 'etl' },
    spec: {
      params: { type: 'object', required: ['source'], properties: { source: { type: 'string' }, limit: { type: 'integer', default: 5 } } },
      nodes: [{ id: 'a', image: 'x' }],
    },
  },
  valid: true,
  message: '',
  revision: 4,
  appliedRevision: 3,
  ...over,
})

function routes(over: Record<string, Route> = {}) {
  return mockFetch({
    'GET /api/ping': { body: { version: 'v1' } },
    'GET /api/projects': { body: project() },
    'GET /api/envs/p/dev': { body: view() },
    'GET /api/run-stats': { body: stats },
    'GET /api/runs': { body: { runs: [row], next: '' } },
    'GET /api/nodeclasses': { body: { nodeClasses: [{ name: 'small', description: '', resources: {} }, { name: 'big', description: '', resources: {} }] } },
    'GET /api/envs/p/dev/secrets': { body: { secrets: ['db-creds'] } },
    'GET /api/projects/p/graph': {
      body: { environments: [{ name: 'dev', nodes: [{ id: 'etl/a', kind: 'node', pipeline: 'etl', label: 'a', phase: 'idle', image: 'x' }], edges: [] }] },
    },
    ...over,
  })
}

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('home', () => {
  it('shows the environment, its bundle, project stats and the 10 newest runs', async () => {
    const f = routes()
    renderApp('/projects/p/dev')
    const env = await screen.findByRole('region', { name: 'Environment' })
    expect(within(env).getByText('Ready')).toBeInTheDocument()
    expect(within(env).getByText('small')).toBeInTheDocument()
    expect(within(env).getByText('p-dev')).toBeInTheDocument()
    expect(await within(env).findByText('3 of 4')).toBeInTheDocument()
    expect(within(env).getByText('revision 4 is being applied')).toBeInTheDocument()
    const tiles = await screen.findByRole('region', { name: 'Run statistics' })
    expect(within(tiles).getByRole('group', { name: 'Succeeded' })).toHaveTextContent('7')
    expect(await screen.findByRole('link', { name: 'etl-100' })).toBeInTheDocument()
    const map = await screen.findByRole('group', { name: 'Graph of dev' })
    expect(within(map).getByText('etl')).toBeInTheDocument()
    expect(f.callsTo('GET /api/run-stats')[0].url.searchParams.get('project')).toBe('p')
    const q = f.callsTo('GET /api/runs')[0].url.searchParams
    expect([q.get('project'), q.get('env'), q.get('limit')]).toEqual(['p', 'dev', '10'])
  })

  it('has the tabs in order, Schedules after Queues, Alerts after Schedules', async () => {
    routes()
    renderApp('/projects/p/dev')
    const strip = await screen.findByRole('tablist', { name: 'Project sections' })
    expect(within(strip).getAllByRole('tab').map((t) => t.textContent)).toEqual(['Home', 'Pipelines', 'Runs', 'Queues', 'Cost', 'Schedules', 'Alerts', 'Secrets', 'Settings'])
  })

  it('says when the environment has no runs', async () => {
    routes({ 'GET /api/runs': { body: { runs: [], next: '' } } })
    renderApp('/projects/p/dev')
    expect(await screen.findByText('No runs yet')).toBeInTheDocument()
  })

  it('says no live runs when history is unavailable and nothing is live', async () => {
    routes({ 'GET /api/runs': { body: { runs: [], next: '', degraded: true } } })
    renderApp('/projects/p/dev')
    expect(await screen.findByText('No live runs')).toBeInTheDocument()
    expect(screen.getByText('The run history cannot be read; only live runs are shown.')).toBeInTheDocument()
  })

  it('says why an environment that is not ready shows no bundle', async () => {
    const f = routes({ 'GET /api/projects': { body: project([{ ...dev, phase: 'Creating', message: 'making namespace' }]) } })
    renderApp('/projects/p/dev')
    expect(await screen.findByText(/making namespace/)).toBeInTheDocument()
    expect(f.callsTo('GET /api/envs/p/dev')).toHaveLength(0)
  })
})

describe('pipelines', () => {
  it('lists pipelines with validity, node count and last run', async () => {
    routes()
    renderApp('/projects/p/dev?tab=pipelines')
    const etl = await screen.findByRole('row', { name: /etl/ })
    expect(within(etl).getByText('Valid')).toBeInTheDocument()
    expect(within(etl).getByText('2')).toBeInTheDocument()
    expect(within(etl).getByText('Succeeded')).toBeInTheDocument()
    expect(within(etl).getByRole('link', { name: 'Open etl' })).toHaveAttribute('href', '/projects/p/dev/pipelines/etl')
    const broken = screen.getByRole('row', { name: /broken/ })
    expect(within(broken).getByText('invalid: node b reads port out of a, which has none')).toBeInTheDocument()
    expect(within(broken).getByText('Never run')).toBeInTheDocument()
  })

  it('deletes a pipeline through the bundle after a confirm', async () => {
    const user = userEvent.setup()
    const f = routes({
      'DELETE /api/envs/p/dev/bundle/pipeline/etl': { body: { revision: 5, applied: true, message: '', valid: null, validMessage: '' } },
    })
    renderApp('/projects/p/dev?tab=pipelines')
    await user.click(await screen.findByRole('button', { name: 'Delete etl' }))
    const dialog = await screen.findByRole('dialog')
    await user.click(within(dialog).getByRole('button', { name: 'Delete' }))
    await waitFor(() => expect(f.callsTo('DELETE /api/envs/p/dev/bundle/pipeline/etl')).toHaveLength(1))
    expect(f.callsTo('DELETE /api/envs/p/dev/bundle/pipeline/etl')[0].url.search).toBe('?wait=60')
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    expect(await screen.findByText('Pipeline "etl" deleted in dev.')).toBeInTheDocument()
  })

  it.each([
    ['a timeout', { status: 504, body: { revision: 5, message: 'the applier did not report within 60s', error: 'the applier did not report within 60s' } }, 'Pipeline "etl" may not have been deleted in dev: the applier did not report within 60s'],
    ['a network error', null, 'Pipeline "etl" may not have been deleted in dev: the console cannot be reached'],
  ] as const)('says a pipeline delete that met %s may not have been deleted, as the canvas does', async (_, answer, text) => {
    const user = userEvent.setup()
    routes({
      'DELETE /api/envs/p/dev/bundle/pipeline/etl': answer
        ? answer
        : () => {
            throw new TypeError('Failed to fetch')
          },
    })
    renderApp('/projects/p/dev?tab=pipelines')
    await user.click(await screen.findByRole('button', { name: 'Delete etl' }))
    const dialog = await screen.findByRole('dialog', { name: 'Delete pipeline "etl"?' })
    await user.click(within(dialog).getByRole('button', { name: 'Delete' }))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent(text)
  })

  it('cannot copy a pipeline that is not valid from its row, and says why', async () => {
    routes()
    renderApp('/projects/p/dev?tab=pipelines')
    const broken = await screen.findByRole('row', { name: /broken/ })
    const copy = within(broken).getByRole('button', { name: 'Copy broken to environment…' })
    expect(copy).toBeDisabled()
    expect(copy).toHaveAccessibleDescription('The pipeline is not valid; fix it before copying.')
    expect(within(screen.getByRole('row', { name: /etl/ })).getByRole('button', { name: 'Copy etl to environment…' })).toBeEnabled()
  })

  it('copies a pipeline to another environment of the project from its row', async () => {
    const user = userEvent.setup()
    const object = { apiVersion: 'runnel.stream/v1alpha1', kind: 'Pipeline', metadata: { name: 'etl' }, spec: { nodes: [{ id: 'a', image: 'x' }] } }
    const f = routes({
      'GET /api/projects': { body: project([dev, { ...dev, name: 'prod', namespace: 'p-prod' }]) },
      'GET /api/envs/p/dev/pipelines/etl': { body: { object, valid: true, message: '', revision: 3, appliedRevision: 3 } },
      'GET /api/envs/p/prod/pipelines/etl': { status: 404, body: { error: 'no pipeline etl' } },
      'PUT /api/envs/p/prod/bundle/pipeline/etl': { body: { revision: 2, applied: true, message: '', valid: true, validMessage: '' } },
    })
    renderApp('/projects/p/dev?tab=pipelines')
    await user.click(await screen.findByRole('button', { name: 'Copy etl to environment…' }))
    const dialog = await screen.findByRole('dialog', { name: 'Copy to environment' })
    expect(await within(dialog).findByRole('combobox', { name: 'Target environment' })).toHaveTextContent('prod')
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    expect(await within(dialog).findByText('Copied to prod and applied.')).toBeInTheDocument()
    expect(JSON.parse(f.callsTo('PUT /api/envs/p/prod/bundle/pipeline/etl')[0].body!)).toEqual(object)
  })

  it('opens the new pipeline dialog and goes to the new pipeline’s canvas', async () => {
    const user = userEvent.setup()
    routes()
    renderApp('/projects/p/dev?tab=pipelines')
    await user.click(await screen.findByRole('button', { name: 'New pipeline' }))
    const dialog = await screen.findByRole('dialog', { name: 'New pipeline' })
    await user.type(within(dialog).getByLabelText('Name'), 'etl')
    expect(within(dialog).getByText('dev already has a pipeline named etl.')).toBeInTheDocument()
    await user.clear(within(dialog).getByLabelText('Name'))
    await user.type(within(dialog).getByLabelText('Name'), 'fresh')
    await user.click(within(dialog).getByRole('button', { name: 'Create' }))
    expect(location()).toBe('/projects/p/dev/pipelines/fresh?new=1')
  })

  it('offers a new pipeline when there is none', async () => {
    const user = userEvent.setup()
    routes({ 'GET /api/envs/p/dev': { body: view({ pipelines: [] }) } })
    renderApp('/projects/p/dev?tab=pipelines')
    await user.click(await screen.findByRole('button', { name: 'New pipeline' }))
    expect(await screen.findByRole('dialog', { name: 'New pipeline' })).toBeInTheDocument()
  })

  it('says when there are no pipelines', async () => {
    routes({ 'GET /api/envs/p/dev': { body: view({ pipelines: [] }) } })
    renderApp('/projects/p/dev?tab=pipelines')
    expect(await screen.findByText('No pipelines')).toBeInTheDocument()
  })

  it('says when the environment is not ready', async () => {
    routes({ 'GET /api/projects': { body: project([{ ...dev, phase: 'Failed', message: 'quota exceeded' }]) } })
    renderApp('/projects/p/dev?tab=pipelines')
    expect(await screen.findByText(/quota exceeded/)).toBeInTheDocument()
  })
})

describe('run dialog', () => {
  it('starts a run with the params and opens it', async () => {
    const user = userEvent.setup()
    const f = routes({
      'GET /api/envs/p/dev/pipelines/etl': { body: pipelineGet() },
      'POST /api/envs/p/dev/runs': { status: 201, body: { name: 'etl-200' } },
    })
    renderApp('/projects/p/dev?tab=pipelines')
    await user.click(await screen.findByRole('button', { name: 'Run etl' }))
    const dialog = await screen.findByRole('dialog', { name: 'Run etl' })
    await user.type(await within(dialog).findByLabelText(/source/), 'gs://in')
    await user.click(within(dialog).getByRole('button', { name: 'Start run' }))
    await waitFor(() => expect(location()).toBe('/projects/p/dev/runs/etl-200'))
    const post = f.callsTo('POST /api/envs/p/dev/runs')
    expect(post).toHaveLength(1)
    expect(JSON.parse(post[0].body!)).toEqual({ pipeline: 'etl', params: { source: 'gs://in', limit: 5 } })
  })

  it('keeps what was typed when the pipeline is read again with a new revision', async () => {
    const user = userEvent.setup()
    let reads = 0
    const f = routes({
      'GET /api/envs/p/dev/pipelines/etl': () => {
        reads++
        if (reads === 1) return { body: pipelineGet() }
        const next = pipelineGet({ revision: 5 })
        next.object.spec.params = { type: 'object', properties: { source: { type: 'string' }, extra: { type: 'string', default: 'x' } } }
        return { body: next }
      },
    })
    const { client } = renderApp('/projects/p/dev?tab=pipelines')
    await user.click(await screen.findByRole('button', { name: 'Run etl' }))
    const dialog = await screen.findByRole('dialog', { name: 'Run etl' })
    await user.type(await within(dialog).findByLabelText(/source/), 'gs://in')
    await client.invalidateQueries({ queryKey: keys.pipeline('p', 'dev', 'etl') })
    expect(await within(dialog).findByLabelText('extra')).toHaveValue('x')
    expect(f.callsTo('GET /api/envs/p/dev/pipelines/etl')).toHaveLength(2)
    expect(within(dialog).getByLabelText(/source/)).toHaveValue('gs://in')
    expect(within(dialog).queryByLabelText(/limit/)).not.toBeInTheDocument()
  })

  it('does not start while a required param is missing', async () => {
    const user = userEvent.setup()
    const f = routes({ 'GET /api/envs/p/dev/pipelines/etl': { body: pipelineGet() } })
    renderApp('/projects/p/dev?tab=pipelines')
    await user.click(await screen.findByRole('button', { name: 'Run etl' }))
    const dialog = await screen.findByRole('dialog', { name: 'Run etl' })
    await within(dialog).findByLabelText(/source/)
    await user.click(within(dialog).getByRole('button', { name: 'Start run' }))
    expect(within(dialog).getByLabelText(/source/)).toHaveAccessibleDescription(/Required/)
    expect(f.callsTo('POST /api/envs/p/dev/runs')).toHaveLength(0)
  })

  it('is disabled with the operator message for an invalid pipeline', async () => {
    const user = userEvent.setup()
    routes({ 'GET /api/envs/p/dev/pipelines/broken': { body: pipelineGet({ valid: false, message: 'node b reads port out of a' }) } })
    renderApp('/projects/p/dev?tab=pipelines')
    await user.click(await screen.findByRole('button', { name: 'Run broken' }))
    const dialog = await screen.findByRole('dialog', { name: 'Run broken' })
    expect(await within(dialog).findByText(/node b reads port out of a/)).toBeInTheDocument()
    expect(within(dialog).getByRole('button', { name: 'Start run' })).toBeDisabled()
  })

  it('shows the server error and stays open', async () => {
    const user = userEvent.setup()
    routes({
      'GET /api/envs/p/dev/pipelines/etl': { body: pipelineGet({ object: { ...pipelineGet().object, spec: { nodes: [] } } }) },
      'POST /api/envs/p/dev/runs': { status: 409, body: { error: 'environment dev of project p is not ready' } },
    })
    renderApp('/projects/p/dev?tab=pipelines')
    await user.click(await screen.findByRole('button', { name: 'Run etl' }))
    const dialog = await screen.findByRole('dialog', { name: 'Run etl' })
    await within(dialog).findByLabelText('Params (JSON)')
    await user.click(within(dialog).getByRole('button', { name: 'Start run' }))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent('is not ready')
  })
})

describe('queues', () => {
  it('lists queues with their counts', async () => {
    routes()
    renderApp('/projects/p/dev?tab=queues')
    const r = await screen.findByRole('row', { name: /jobs/ })
    for (const [label, n] of [['Waiting', '4'], ['Retrying', '1'], ['Running', '2'], ['Done', '30'], ['Failed', '3']]) {
      expect(within(r).getByLabelText(label)).toHaveTextContent(n)
    }
    expect(within(r).getByText('Ready')).toBeInTheDocument()
    expect(within(r).getByText('2m 5s')).toBeInTheDocument()
  })

  it('pushes items and shows the result of each', async () => {
    const user = userEvent.setup()
    const f = routes({
      'POST /api/envs/p/dev/queues/jobs/items': {
        body: {
          results: [
            { id: 'k1', result: 'created', state: 'waiting' },
            { id: 'k2', result: 'error', error: 'data does not match the params schema' },
          ],
        },
      },
    })
    renderApp('/projects/p/dev?tab=queues')
    await user.click(await screen.findByRole('button', { name: 'Push items to jobs' }))
    const dialog = await screen.findByRole('dialog')
    const editor = within(dialog).getByLabelText('Items (JSON)')
    await user.clear(editor)
    await user.type(editor, '[[{{"key": "k1", "data": {{}}, {{"key": "k2", "data": {{"x": 1}}]')
    await user.click(within(dialog).getByRole('button', { name: 'Push' }))
    const results = await within(dialog).findByRole('table', { name: 'Push results' })
    expect(within(results).getByRole('row', { name: /k1/ })).toHaveTextContent('created')
    expect(within(results).getByRole('row', { name: /k2/ })).toHaveTextContent('data does not match the params schema')
    expect(JSON.parse(f.callsTo('POST /api/envs/p/dev/queues/jobs/items')[0].body!)).toEqual({
      items: [
        { key: 'k1', data: {} },
        { key: 'k2', data: { x: 1 } },
      ],
    })
  })

  it('refuses items that are not an array of {key, data}', async () => {
    const user = userEvent.setup()
    const f = routes()
    renderApp('/projects/p/dev?tab=queues')
    await user.click(await screen.findByRole('button', { name: 'Push items to jobs' }))
    const dialog = await screen.findByRole('dialog')
    const editor = within(dialog).getByLabelText('Items (JSON)')
    await user.clear(editor)
    await user.type(editor, '[[{{"key": "k1"}]')
    await user.click(within(dialog).getByRole('button', { name: 'Push' }))
    expect(editor).toHaveAccessibleDescription(/Item 1 has no data/)
    expect(f.callsTo('POST /api/envs/p/dev/queues/jobs/items')).toHaveLength(0)
  })

  it('says when there are no queues, and offers to create one', async () => {
    const user = userEvent.setup()
    routes({ 'GET /api/envs/p/dev': { body: view({ queues: [] }) }, 'GET /api/envs/p/dev/bundle': { body: bundleOf() } })
    renderApp('/projects/p/dev?tab=queues')
    expect(await screen.findByText('No queues')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'New queue' }))
    expect(await screen.findByRole('dialog', { name: 'New queue' })).toBeInTheDocument()
  })

  const jobsObject = { apiVersion: 'runnel.stream/v1alpha1', kind: 'Queue', metadata: { name: 'jobs' }, spec: { pipelineRef: { name: 'etl' }, maxAttempts: 7 } }
  const bundleOf = (...objects: unknown[]) => ({ revision: 4, appliedRevision: 3, objects })
  const written = { revision: 5, applied: true, message: '', valid: null, validMessage: '' }

  it('creates a queue from the New queue button, offering the pipelines of the environment', async () => {
    const user = userEvent.setup()
    const f = routes({
      'GET /api/envs/p/dev/bundle': { body: bundleOf(jobsObject) },
      'PUT /api/envs/p/dev/bundle/queue/videos': { body: written },
    })
    renderApp('/projects/p/dev?tab=queues')
    await screen.findByRole('row', { name: /jobs/ })
    await user.click(screen.getByRole('button', { name: 'New queue' }))
    const dialog = await screen.findByRole('dialog', { name: 'New queue' })
    await user.type(within(dialog).getByRole('textbox', { name: 'Name' }), 'videos')
    await user.click(within(dialog).getByRole('combobox', { name: 'Pipeline' }))
    expect(screen.getAllByRole('option').map((o) => o.textContent)).toEqual(['None (items wait)', 'etl', 'broken'])
    await user.click(screen.getByRole('option', { name: 'broken' }))
    const envReads = f.callsTo('GET /api/envs/p/dev').length
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
    expect(JSON.parse(f.callsTo('PUT /api/envs/p/dev/bundle/queue/videos')[0].body!).spec).toEqual({ pipelineRef: { name: 'broken' } })
    expect(await screen.findByText('Queue "videos" saved in dev.')).toBeInTheDocument()
    await waitFor(() => expect(f.callsTo('GET /api/envs/p/dev').length).toBeGreaterThan(envReads))
  })

  it('edits a queue as the bundle holds it', async () => {
    const user = userEvent.setup()
    const f = routes({
      'GET /api/envs/p/dev/bundle': { body: bundleOf(jobsObject) },
      'PUT /api/envs/p/dev/bundle/queue/jobs': { body: written },
    })
    renderApp('/projects/p/dev?tab=queues')
    const r = await screen.findByRole('row', { name: /jobs/ })
    await waitFor(() => expect(within(r).getByRole('button', { name: 'Edit jobs' })).toBeEnabled())
    await user.click(within(r).getByRole('button', { name: 'Edit jobs' }))
    const dialog = await screen.findByRole('dialog', { name: 'Edit queue jobs' })
    expect(within(dialog).getByRole('textbox', { name: 'Max attempts' })).toHaveValue('7')
    expect(within(dialog).getByRole('textbox', { name: 'Max concurrent' })).toHaveValue('')
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
    expect(JSON.parse(f.callsTo('PUT /api/envs/p/dev/bundle/queue/jobs')[0].body!)).toEqual(jobsObject)
  })

  it('deletes a queue after saying what goes with it', async () => {
    const user = userEvent.setup()
    const f = routes({
      'GET /api/envs/p/dev/bundle': { body: bundleOf(jobsObject) },
      'DELETE /api/envs/p/dev/bundle/queue/jobs': { body: { revision: 5, applied: true, message: '', valid: null, validMessage: '' } },
    })
    renderApp('/projects/p/dev?tab=queues')
    const r = await screen.findByRole('row', { name: /jobs/ })
    await waitFor(() => expect(within(r).getByRole('button', { name: 'Delete jobs' })).toBeEnabled())
    await user.click(within(r).getByRole('button', { name: 'Delete jobs' }))
    const dialog = await screen.findByRole('dialog', { name: 'Delete queue "jobs"?' })
    expect(dialog).toHaveTextContent('Its runs are deleted with it, those in progress too')
    expect(dialog).toHaveTextContent('its items, waiting or finished, are deleted')
    await user.click(within(dialog).getByRole('button', { name: 'Delete' }))
    await waitFor(() => expect(f.callsTo('DELETE /api/envs/p/dev/bundle/queue/jobs')).toHaveLength(1))
    expect(await screen.findByText('Queue "jobs" deleted in dev.')).toBeInTheDocument()
  })

  // Two environments, each with a queue named jobs in its bundle: a write
  // that followed the route instead of the queue would land in prod.
  const twoEnvs = (over: Record<string, Route> = {}) =>
    routes({
      'GET /api/projects': { body: project([dev, { ...dev, name: 'prod', namespace: 'p-prod' }]) },
      'GET /api/envs/p/prod': { body: view({ namespace: 'p-prod' }) },
      'GET /api/envs/p/dev/bundle': { body: bundleOf(jobsObject) },
      'GET /api/envs/p/prod/bundle': { body: bundleOf(jobsObject) },
      ...over,
    })
  // prod is read first, so that coming back to it shows it at once (from
  // the cache) rather than through a loading screen.
  const visitProdThenDev = async () => {
    renderApp('/projects/p/prod?tab=queues')
    await waitFor(() => expect(within(screen.getByRole('row', { name: /jobs/ })).getByRole('button', { name: 'Edit jobs' })).toBeEnabled())
    navigateTo('/projects/p/dev?tab=queues')
    await waitFor(() => expect(location()).toBe('/projects/p/dev?tab=queues'))
  }
  const writesTo = (f: ReturnType<typeof routes>, method: string) =>
    f.calls.filter((c) => c.method === method && c.url.pathname.includes('/bundle/'))

  it('drops an open Edit when the environment changes, and writes nowhere', async () => {
    const user = userEvent.setup()
    const f = twoEnvs()
    await visitProdThenDev()
    const r = await screen.findByRole('row', { name: /jobs/ })
    await waitFor(() => expect(within(r).getByRole('button', { name: 'Edit jobs' })).toBeEnabled())
    await user.click(within(r).getByRole('button', { name: 'Edit jobs' }))
    await screen.findByRole('dialog', { name: 'Edit queue jobs' })
    navigateTo('/projects/p/prod?tab=queues')
    await waitFor(() => expect(location()).toBe('/projects/p/prod?tab=queues'))
    await screen.findByRole('row', { name: /jobs/ })
    expect(screen.queryByRole('dialog')).toBeNull()
    expect(writesTo(f, 'PUT')).toHaveLength(0)
  })

  it('drops an open Delete confirm when the environment changes, and deletes nothing', async () => {
    const user = userEvent.setup()
    const f = twoEnvs()
    await visitProdThenDev()
    const r = await screen.findByRole('row', { name: /jobs/ })
    await waitFor(() => expect(within(r).getByRole('button', { name: 'Delete jobs' })).toBeEnabled())
    await user.click(within(r).getByRole('button', { name: 'Delete jobs' }))
    await screen.findByRole('dialog', { name: 'Delete queue "jobs"?' })
    navigateTo('/projects/p/prod?tab=queues')
    await waitFor(() => expect(location()).toBe('/projects/p/prod?tab=queues'))
    await screen.findByRole('row', { name: /jobs/ })
    expect(screen.queryByRole('dialog')).toBeNull()
    expect(writesTo(f, 'DELETE')).toHaveLength(0)
  })

  it("closes another tab's dialog (Push items) when the environment changes", async () => {
    const user = userEvent.setup()
    twoEnvs()
    renderApp('/projects/p/dev?tab=queues')
    await user.click(await screen.findByRole('button', { name: 'Push items to jobs' }))
    await screen.findByRole('dialog', { name: 'Push items to jobs' })
    navigateTo('/projects/p/prod?tab=queues')
    await waitFor(() => expect(location()).toBe('/projects/p/prod?tab=queues'))
    await screen.findByRole('row', { name: /jobs/ })
    expect(screen.queryByRole('dialog')).toBeNull()
  })

  it('lists a queue the bundle holds but that is not live as Not applied, with Edit and Delete and no Push', async () => {
    const user = userEvent.setup()
    const pending = { apiVersion: 'runnel.stream/v1alpha1', kind: 'Queue', metadata: { name: 'later' }, spec: { pipelineRef: { name: 'etl' } } }
    routes({
      'GET /api/envs/p/dev': {
        body: view({
          bundle: { revision: 4, appliedRevision: 4, objects: [{ kind: 'Queue', name: 'later', applied: false, message: 'spec.maxAttempts: must be at least 1' }], conditions: [] },
        }),
      },
      'GET /api/envs/p/dev/bundle': { body: bundleOf(jobsObject, pending) },
    })
    renderApp('/projects/p/dev?tab=queues')
    const r = await screen.findByRole('row', { name: /later/ })
    const rows = screen.getAllByRole('row')
    expect(rows.indexOf(r)).toBeGreaterThan(rows.indexOf(screen.getByRole('row', { name: /jobs/ })))
    expect(within(r).getByText('Not applied')).toBeInTheDocument()
    expect(within(r).getByText('spec.maxAttempts: must be at least 1')).toBeInTheDocument()
    expect(within(r).queryByRole('button', { name: 'Push items to later' })).toBeNull()
    expect(within(r).getByRole('button', { name: 'Delete later' })).toBeEnabled()
    await user.click(within(r).getByRole('button', { name: 'Edit later' }))
    expect(await screen.findByRole('dialog', { name: 'Edit queue later' })).toBeInTheDocument()
  })

  it('lists bundle-only queues when no queue is live', async () => {
    const pending = { apiVersion: 'runnel.stream/v1alpha1', kind: 'Queue', metadata: { name: 'later' } }
    routes({ 'GET /api/envs/p/dev': { body: view({ queues: [] }) }, 'GET /api/envs/p/dev/bundle': { body: bundleOf(pending) } })
    renderApp('/projects/p/dev?tab=queues')
    const r = await screen.findByRole('row', { name: /later/ })
    expect(within(r).getByText('Not applied')).toBeInTheDocument()
  })

  for (const [what, answer, text] of [
    ['a timeout', { status: 504, body: { revision: 5, message: 'the applier did not report within 60s', error: 'the applier did not report within 60s' } }, 'Queue "jobs" may not have been deleted in dev: the applier did not report within 60s'],
    ['a network error', null, 'Queue "jobs" may not have been deleted in dev: the console cannot be reached'],
  ] as const) {
    it(`says a delete that met ${what} may not have been applied, and stays open`, async () => {
      const user = userEvent.setup()
      routes({
        'GET /api/envs/p/dev/bundle': { body: bundleOf(jobsObject) },
        'DELETE /api/envs/p/dev/bundle/queue/jobs': answer
          ? answer
          : () => {
              throw new TypeError('Failed to fetch')
            },
      })
      renderApp('/projects/p/dev?tab=queues')
      const r = await screen.findByRole('row', { name: /jobs/ })
      await waitFor(() => expect(within(r).getByRole('button', { name: 'Delete jobs' })).toBeEnabled())
      await user.click(within(r).getByRole('button', { name: 'Delete jobs' }))
      const dialog = await screen.findByRole('dialog', { name: 'Delete queue "jobs"?' })
      await user.click(within(dialog).getByRole('button', { name: 'Delete' }))
      expect(await within(dialog).findByRole('alert')).toHaveTextContent(text)
    })
  }

  it("tells the applier's message when a delete was not applied", async () => {
    const user = userEvent.setup()
    routes({
      'GET /api/envs/p/dev/bundle': { body: bundleOf(jobsObject) },
      'DELETE /api/envs/p/dev/bundle/queue/jobs': { body: { revision: 5, applied: false, message: 'prune failed: <b>forbidden</b>', valid: null, validMessage: '' } },
    })
    renderApp('/projects/p/dev?tab=queues')
    const r = await screen.findByRole('row', { name: /jobs/ })
    await waitFor(() => expect(within(r).getByRole('button', { name: 'Delete jobs' })).toBeEnabled())
    await user.click(within(r).getByRole('button', { name: 'Delete jobs' }))
    await user.click(within(await screen.findByRole('dialog')).getByRole('button', { name: 'Delete' }))
    expect(await screen.findByText('Queue "jobs" removed from the bundle of dev.')).toBeInTheDocument()
    expect(screen.getByText('prune failed: <b>forbidden</b>')).toBeInTheDocument()
  })

  it('keeps a queue made outside the bundle from being edited or deleted here', async () => {
    routes({ 'GET /api/envs/p/dev/bundle': { body: bundleOf() } })
    renderApp('/projects/p/dev?tab=queues')
    const r = await screen.findByRole('row', { name: /jobs/ })
    expect(await within(r).findByText("Not managed by this environment's bundle.")).toBeInTheDocument()
    expect(within(r).getByRole('button', { name: 'Edit jobs' })).toBeDisabled()
    expect(within(r).getByRole('button', { name: 'Delete jobs' })).toBeDisabled()
    expect(within(r).getByRole('button', { name: 'Push items to jobs' })).toBeEnabled()
  })
})

describe('secrets', () => {
  it('replaces a secret without ever showing its value, and forgets what was typed', async () => {
    const user = userEvent.setup()
    const f = routes({ 'PUT /api/envs/p/dev/secrets/db-creds': { status: 204 } })
    const { client } = renderApp('/projects/p/dev?tab=secrets')
    await user.click(await screen.findByRole('button', { name: 'Replace db-creds' }))
    let dialog = await screen.findByRole('dialog')
    expect(within(dialog).getByLabelText('Name')).toHaveValue('db-creds')
    expect(within(dialog).getByLabelText('Name')).toHaveAttribute('readonly')
    const value = within(dialog).getByLabelText('Value 1')
    expect(value).toHaveAttribute('type', 'password')
    expect(value).toHaveValue('')
    await user.type(within(dialog).getByLabelText('Key 1'), 'password')
    await user.type(value, 'hunter2')
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    expect(JSON.parse(f.callsTo('PUT /api/envs/p/dev/secrets/db-creds')[0].body!)).toEqual({ data: { password: 'hunter2' } })
    expect(document.body.textContent).not.toContain('hunter2')
    // Nothing the app caches holds the value once the dialog is closed.
    await waitFor(() => expect(JSON.stringify(client.getMutationCache().getAll().map((m) => m.state))).not.toContain('hunter2'))
    expect(JSON.stringify(client.getQueryCache().getAll().map((q) => q.state.data))).not.toContain('hunter2')
    // Opened again, the dialog starts empty.
    await user.click(screen.getByRole('button', { name: 'Replace db-creds' }))
    dialog = await screen.findByRole('dialog')
    expect(within(dialog).getByLabelText('Value 1')).toHaveValue('')
    expect(within(dialog).getByLabelText('Key 1')).toHaveValue('')
  })

  it('stays open while a save is in flight', async () => {
    const user = userEvent.setup()
    routes({ 'PUT /api/envs/p/dev/secrets/db-creds': { status: 204 } })
    const answer = globalThis.fetch
    let release = () => {}
    vi.stubGlobal('fetch', (input: RequestInfo | URL, init?: RequestInit) =>
      init?.method === 'PUT' ? new Promise<Response>((resolve) => (release = () => resolve(answer(input, init)))) : answer(input, init),
    )
    renderApp('/projects/p/dev?tab=secrets')
    await user.click(await screen.findByRole('button', { name: 'Replace db-creds' }))
    const dialog = await screen.findByRole('dialog')
    await user.type(within(dialog).getByLabelText('Key 1'), 'k')
    await user.type(within(dialog).getByLabelText('Value 1'), 'v')
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    await user.keyboard('{Escape}')
    expect(screen.getByRole('dialog')).toBeInTheDocument()
    release()
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
  })

  it('creates a secret with several keys and checks the name', async () => {
    const user = userEvent.setup()
    const f = routes({ 'PUT /api/envs/p/dev/secrets/api-token': { status: 204 } })
    renderApp('/projects/p/dev?tab=secrets')
    await user.click(await screen.findByRole('button', { name: 'New secret' }))
    const dialog = await screen.findByRole('dialog')
    await user.type(within(dialog).getByLabelText('Name'), 'runnel-x')
    expect(within(dialog).getByText(/Runnel's own/)).toBeInTheDocument()
    await user.clear(within(dialog).getByLabelText('Name'))
    await user.type(within(dialog).getByLabelText('Name'), 'api-token')
    await user.type(within(dialog).getByLabelText('Key 1'), 'id')
    await user.type(within(dialog).getByLabelText('Value 1'), 'a')
    await user.click(within(dialog).getByRole('button', { name: 'Add key' }))
    await user.type(within(dialog).getByLabelText('Key 2'), 'secret')
    await user.type(within(dialog).getByLabelText('Value 2'), 'b')
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(f.callsTo('PUT /api/envs/p/dev/secrets/api-token')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('PUT /api/envs/p/dev/secrets/api-token')[0].body!)).toEqual({ data: { id: 'a', secret: 'b' } })
    expect(await screen.findByText('Secret "api-token" saved in dev.')).toBeInTheDocument()
  })

  it('deletes a secret after a confirm', async () => {
    const user = userEvent.setup()
    const f = routes({ 'DELETE /api/envs/p/dev/secrets/db-creds': { status: 204 } })
    renderApp('/projects/p/dev?tab=secrets')
    await user.click(await screen.findByRole('button', { name: 'Delete db-creds' }))
    const dialog = await screen.findByRole('dialog', { name: 'Delete secret "db-creds"?' })
    await user.click(within(dialog).getByRole('button', { name: 'Delete' }))
    await waitFor(() => expect(f.callsTo('DELETE /api/envs/p/dev/secrets/db-creds')).toHaveLength(1))
    expect(await screen.findByText('Secret "db-creds" deleted in dev.')).toBeInTheDocument()
  })

  it('says when there are no secrets', async () => {
    routes({ 'GET /api/envs/p/dev/secrets': { body: { secrets: [] } } })
    renderApp('/projects/p/dev?tab=secrets')
    expect(await screen.findByText('No secrets')).toBeInTheDocument()
  })
})

describe('settings', () => {
  it('lists environments and adds one with a node class', async () => {
    const user = userEvent.setup()
    const f = routes({ 'POST /api/projects/p/environments': { status: 202 } })
    renderApp('/projects/p/dev?tab=settings')
    const r = await screen.findByRole('row', { name: /dev/ })
    expect(within(r).getByText('p-dev')).toBeInTheDocument()
    expect(within(r).getByText('small')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Add environment' }))
    const dialog = await screen.findByRole('dialog')
    await user.type(within(dialog).getByLabelText('Name'), 'Prod')
    expect(within(dialog).getByText(/lowercase/)).toBeInTheDocument()
    await user.clear(within(dialog).getByLabelText('Name'))
    await user.type(within(dialog).getByLabelText('Name'), 'prod')
    await user.click(within(dialog).getByRole('combobox', { name: 'Node class' }))
    await user.click(await screen.findByRole('option', { name: 'big' }))
    await user.click(within(dialog).getByRole('button', { name: 'Add' }))
    await waitFor(() => expect(f.callsTo('POST /api/projects/p/environments')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('POST /api/projects/p/environments')[0].body!)).toEqual({ name: 'prod', nodeClass: 'big' })
  })

  it('removes an environment after a confirm', async () => {
    const user = userEvent.setup()
    const f = routes({ 'DELETE /api/projects/p/environments/dev': { status: 202 } })
    renderApp('/projects/p/dev?tab=settings')
    await user.click(await screen.findByRole('button', { name: 'Remove dev' }))
    const dialog = await screen.findByRole('dialog')
    expect(dialog).toHaveTextContent(/waits for its runs to end/)
    await user.click(within(dialog).getByRole('button', { name: 'Remove dev' }))
    await waitFor(() => expect(f.callsTo('DELETE /api/projects/p/environments/dev')).toHaveLength(1))
  })

  it('shows the live runs an environment being removed waits for, with stop one and stop all', async () => {
    const user = userEvent.setup()
    const removing: EnvSummary = {
      ...dev,
      phase: 'Removing',
      liveRuns: [
        { name: 'etl-1', pipeline: 'etl', phase: 'Running' },
        { name: 'etl-2', pipeline: 'etl', phase: 'Pending' },
      ],
    }
    const f = routes({
      'GET /api/projects': { body: project([removing]) },
      'POST /api/envs/p/dev/runs/etl-1/stop': { body: { name: 'etl-1', phase: 'Running', stopped: true, message: 'asked' } },
      'POST /api/envs/p/dev/runs/etl-2/stop': { body: { name: 'etl-2', phase: 'Pending', stopped: true, message: 'asked' } },
    })
    renderApp('/projects/p/dev?tab=settings')
    const card = await screen.findByRole('region', { name: 'Live runs of dev' })
    expect(within(card).getByRole('row', { name: /etl-1/ })).toHaveTextContent('Running')
    expect(within(card).getByRole('row', { name: /etl-2/ })).toHaveTextContent('Pending')
    expect(screen.getByRole('button', { name: 'Remove dev' })).toBeDisabled()

    await user.click(within(card).getByRole('button', { name: 'Stop etl-1' }))
    let dialog = await screen.findByRole('dialog')
    await user.click(within(dialog).getByRole('button', { name: 'Stop etl-1' }))
    await waitFor(() => expect(f.callsTo('POST /api/envs/p/dev/runs/etl-1/stop')).toHaveLength(1))
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())

    await user.click(within(card).getByRole('button', { name: 'Stop all' }))
    dialog = await screen.findByRole('dialog')
    await user.click(within(dialog).getByRole('button', { name: 'Stop all runs' }))
    await waitFor(() => expect(f.callsTo('POST /api/envs/p/dev/runs/etl-2/stop')).toHaveLength(1))
    expect(f.callsTo('POST /api/envs/p/dev/runs/etl-1/stop')).toHaveLength(2)
  })

  it('deletes the project only once its name is typed', async () => {
    const user = userEvent.setup()
    const f = routes({ 'DELETE /api/projects/p': { status: 202 } })
    renderApp('/projects/p/dev?tab=settings')
    await user.click(await screen.findByRole('button', { name: 'Delete project' }))
    const dialog = await screen.findByRole('dialog')
    const confirm = within(dialog).getByRole('button', { name: 'Delete p' })
    expect(confirm).toBeDisabled()
    await user.type(within(dialog).getByLabelText(/Type p to confirm/), 'p')
    await user.click(confirm)
    await waitFor(() => expect(f.callsTo('DELETE /api/projects/p')).toHaveLength(1))
    await waitFor(() => expect(location()).toBe('/projects'))
  })
})
