import { cleanup, fireEvent, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { dayTime } from '../../components/common/RunFilters'
import type { EnvSummary, EnvView, ProjectSummary, RunRow, RunsPage } from '../../lib/types'
import { location, navigationType, renderApp } from '../../test/render'
import { FakeEventSource, mockFetch, type MockRequest, type Route } from '../../test/server'

const dev: EnvSummary = { name: 'dev', namespace: 'p-dev', phase: 'Ready', message: '', appliedRevision: 3, nodeClass: 'small' }

const view: EnvView = {
  namespace: 'p-dev',
  phase: 'Ready',
  bundle: { revision: 3, appliedRevision: 3, objects: [], conditions: [] },
  pipelines: [
    { name: 'etl', valid: true, message: '', nodes: [], edges: [] },
    { name: 'load', valid: true, message: '', nodes: [], edges: [] },
  ],
  queues: [],
  runs: [],
}

const run = (n: number, over: Partial<RunRow> = {}): RunRow => ({
  uid: `u${n}`,
  name: `etl-${n}`,
  project: 'p',
  environment: 'dev',
  pipeline: 'etl',
  phase: 'succeeded',
  message: '',
  summary: '',
  startedBy: { via: 'console' },
  createdAt: '2026-12-14T10:00:00Z',
  startedAt: '2026-12-14T10:00:00Z',
  endedAt: '2026-12-14T10:01:00Z',
  nodes: 1,
  nodesDone: 1,
  bytes: 0,
  live: false,
  ...over,
})

function routes(runs: Route, over: Record<string, Route> = {}) {
  return mockFetch({
    'GET /api/ping': { body: { version: 'v1' } },
    'GET /api/projects': { body: [{ name: 'p', environments: [dev] }] satisfies ProjectSummary[] },
    'GET /api/envs/p/dev': { body: view },
    'GET /api/runs': runs,
    ...over,
  })
}

const page = (runs: RunRow[], next = '', degraded?: boolean): RunsPage => ({ runs, next, ...(degraded ? { degraded } : {}) })

// The query string of the latest runs list request.
function lastQuery(calls: MockRequest[]): URLSearchParams {
  return calls.at(-1)!.url.searchParams
}

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('runs tab', () => {
  it('sends the filters of the URL with the project and environment, and shows them', async () => {
    const f = routes({ body: page([run(1)]) })
    const from = '2026-12-01T00:00:00.000Z'
    renderApp(`/projects/p/dev?tab=runs&phase=failed&phase=running&pipeline=gone&startedBy=queue&label=team%3Ddata&label=tier&q=nightly&from=${from}`)
    expect(await screen.findByRole('link', { name: 'etl-1' })).toBeInTheDocument()

    const q = lastQuery(f.callsTo('GET /api/runs'))
    expect(q.get('project')).toBe('p')
    expect(q.get('env')).toBe('dev')
    expect(q.getAll('phase')).toEqual(['failed', 'running'])
    expect(q.get('pipeline')).toBe('gone')
    expect(q.get('startedBy')).toBe('queue')
    expect(q.getAll('label')).toEqual(['team=data', 'tier'])
    expect(q.get('q')).toBe('nightly')
    expect(q.get('from')).toBe(from)
    expect(q.has('to')).toBe(false)
    expect(q.has('cursor')).toBe(false)

    expect(screen.getByRole('button', { name: 'failed' })).toHaveAttribute('aria-pressed', 'true')
    expect(screen.getByRole('button', { name: 'succeeded' })).toHaveAttribute('aria-pressed', 'false')
    expect(screen.getByRole('combobox', { name: 'Pipeline' })).toHaveTextContent('gone')
    expect(screen.getByRole('combobox', { name: 'Started by' })).toHaveTextContent('queue')
    expect(screen.getByRole('textbox', { name: 'Search runs' })).toHaveValue('nightly')
    expect(screen.getByRole('button', { name: 'Remove label team=data' })).toBeInTheDocument()
  })

  it('leaves out a phase or startedBy the API would refuse', async () => {
    const f = routes({ body: page([run(1)]) })
    renderApp('/projects/p/dev?tab=runs&phase=cascaded,failed&startedBy=robot')
    await screen.findByRole('link', { name: 'etl-1' })
    const q = lastQuery(f.callsTo('GET /api/runs'))
    expect(q.getAll('phase')).toEqual(['failed'])
    expect(q.has('startedBy')).toBe(false)
    expect(screen.queryByRole('button', { name: 'cascaded' })).not.toBeInTheDocument()
  })

  it('writes a changed filter to the URL beside the tab, and requests it', async () => {
    const user = userEvent.setup()
    const f = routes({ body: page([run(1)]) })
    renderApp('/projects/p/dev?tab=runs')
    await screen.findByRole('link', { name: 'etl-1' })

    await user.click(screen.getByRole('button', { name: 'failed' }))
    await waitFor(() => expect(location()).toBe('/projects/p/dev?tab=runs&phase=failed'))
    // A filter change replaces the history entry: Back leaves the tab.
    expect(navigationType()).toBe('REPLACE')
    await waitFor(() => expect(lastQuery(f.callsTo('GET /api/runs')).getAll('phase')).toEqual(['failed']))

    await user.click(screen.getByRole('button', { name: 'pending' }))
    // Phases are kept in the API's order, whatever the order of clicks.
    await waitFor(() => expect(location()).toBe('/projects/p/dev?tab=runs&phase=pending&phase=failed'))

    await user.click(screen.getByRole('combobox', { name: 'Pipeline' }))
    await user.click(await screen.findByRole('option', { name: 'load' }))
    await waitFor(() => expect(new URLSearchParams(location().split('?')[1]).get('pipeline')).toBe('load'))

    await user.click(screen.getByRole('combobox', { name: 'Started by' }))
    expect(screen.getAllByRole('option').map((o) => o.textContent)).toEqual(['Started by anyone', 'console', 'mcp', 'cli', 'queue', 'run', 'kubectl', 'cron'])
    await user.click(screen.getByRole('option', { name: 'cron' }))

    await user.type(screen.getByRole('textbox', { name: 'Search runs' }), 'etl-9{Enter}')
    await user.type(screen.getByRole('textbox', { name: 'Add label filter' }), 'team=data{Enter}')
    await waitFor(() => expect(screen.getByRole('button', { name: 'Remove label team=data' })).toBeInTheDocument())

    const url = new URLSearchParams(location().split('?')[1])
    expect(url.get('tab')).toBe('runs')
    expect(url.get('startedBy')).toBe('cron')
    expect(url.get('q')).toBe('etl-9')
    expect(url.getAll('label')).toEqual(['team=data'])

    const q = lastQuery(f.callsTo('GET /api/runs'))
    expect([q.get('pipeline'), q.get('startedBy'), q.get('q'), q.getAll('label')]).toEqual(['load', 'cron', 'etl-9', ['team=data']])
    expect(q.getAll('phase')).toEqual(['pending', 'failed'])
  })

  it('offers the environment’s pipelines and the one in the URL', async () => {
    const user = userEvent.setup()
    routes({ body: page([run(1)]) })
    renderApp('/projects/p/dev?tab=runs&pipeline=gone')
    await screen.findByRole('link', { name: 'etl-1' })
    await user.click(screen.getByRole('combobox', { name: 'Pipeline' }))
    await waitFor(() => expect(screen.getAllByRole('option').map((o) => o.textContent)).toEqual(['All pipelines', 'etl', 'gone', 'load']))
  })

  it('turns date inputs into RFC 3339 times, and a preset into from-now', async () => {
    const f = routes({ body: page([run(1)]) })
    renderApp('/projects/p/dev?tab=runs&to=2026-01-01T00:00:00Z')
    await screen.findByRole('link', { name: 'etl-1' })

    fireEvent.change(screen.getByLabelText('From'), { target: { value: '2026-12-01' } })
    fireEvent.change(screen.getByLabelText('To'), { target: { value: '2026-12-10' } })
    let url = new URLSearchParams(location().split('?')[1])
    // To takes the whole day: the API's to is exclusive.
    expect(url.get('from')).toBe(dayTime('2026-12-01'))
    expect(url.get('to')).toBe(dayTime('2026-12-11'))
    expect(screen.getByLabelText('From')).toHaveValue('2026-12-01')
    expect(screen.getByLabelText('To')).toHaveValue('2026-12-10')
    await waitFor(() => expect(lastQuery(f.callsTo('GET /api/runs')).get('to')).toBe(dayTime('2026-12-11')))

    const before = Date.now()
    fireEvent.click(screen.getByRole('button', { name: 'Last 24 h' }))
    url = new URLSearchParams(location().split('?')[1])
    expect(url.has('to')).toBe(false)
    const from = Date.parse(url.get('from')!)
    expect(from).toBeGreaterThanOrEqual(before - 24 * 3600_000)
    expect(from).toBeLessThanOrEqual(Date.now() - 24 * 3600_000)
    expect(url.get('from')).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$/)
    expect(url.get('tab')).toBe('runs')
  })

  it('appends the next page, and starts again from the first when a filter changes', async () => {
    const user = userEvent.setup()
    const f = routes((req) => {
      const cursor = req.url.searchParams.get('cursor')
      if (req.url.searchParams.has('phase')) return { body: page([run(9, { phase: 'failed' })]) }
      return { body: cursor === 'c2' ? page([run(3), run(4)]) : page([run(1), run(2)], 'c2') }
    })
    renderApp('/projects/p/dev?tab=runs')
    await screen.findByRole('link', { name: 'etl-1' })
    expect(screen.getByText('2 runs shown')).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'Load more' }))
    expect(await screen.findByRole('link', { name: 'etl-4' })).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'etl-1' })).toBeInTheDocument()
    expect(screen.getByText('4 runs')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Load more' })).not.toBeInTheDocument()
    expect(lastQuery(f.callsTo('GET /api/runs')).get('cursor')).toBe('c2')

    await user.click(screen.getByRole('button', { name: 'failed' }))
    expect(await screen.findByRole('link', { name: 'etl-9' })).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'etl-4' })).not.toBeInTheDocument()
    const q = lastQuery(f.callsTo('GET /api/runs'))
    expect(q.getAll('phase')).toEqual(['failed'])
    expect(q.has('cursor')).toBe(false)
  })

  it('shows the live rows under a banner when history is unavailable', async () => {
    routes({ body: page([run(1, { phase: 'running', live: true })], '', true) })
    renderApp('/projects/p/dev?tab=runs')
    expect(await screen.findByText('Run history is unavailable; showing live runs only')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: /^etl-1/ })).toBeInTheDocument()
    expect(screen.getByLabelText('Live')).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it('says when no run matches, and clears the filters but keeps the tab', async () => {
    const user = userEvent.setup()
    const f = routes((req) => ({ body: page(req.url.searchParams.has('q') ? [] : [run(1)]) }))
    renderApp('/projects/p/dev?tab=runs&q=nothing&phase=failed')
    expect(await screen.findByText('No runs match')).toBeInTheDocument()

    const empty = screen.getByText('No runs match').parentElement!
    await user.click(within(empty).getByRole('button', { name: 'Clear filters' }))
    await waitFor(() => expect(location()).toBe('/projects/p/dev?tab=runs'))
    expect(await screen.findByRole('link', { name: 'etl-1' })).toBeInTheDocument()
    const q = lastQuery(f.callsTo('GET /api/runs'))
    expect([...q.keys()].sort()).toEqual(['env', 'project'])
  })

  it('says no live runs, not no runs, when history is unavailable and nothing is live', async () => {
    routes({ body: page([], '', true) })
    renderApp('/projects/p/dev?tab=runs')
    expect(await screen.findByText('No live runs')).toBeInTheDocument()
    expect(screen.getByText('The run history cannot be read; only live runs are shown.')).toBeInTheDocument()
    expect(screen.queryByText('No runs yet')).not.toBeInTheDocument()
  })

  it('says when the environment has no runs at all', async () => {
    routes({ body: page([]) })
    renderApp('/projects/p/dev?tab=runs')
    expect(await screen.findByText('No runs yet')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Clear filters' })).not.toBeInTheDocument()
  })

  it('shows the API’s refusal with the filters still there to change', async () => {
    routes({ status: 400, body: { error: 'label key "bad key": name part must consist of alphanumeric characters' } })
    renderApp('/projects/p/dev?tab=runs&label=bad%20key')
    const alert = await screen.findByRole('alert')
    expect(alert).toHaveTextContent('Runs cannot be read')
    expect(alert).toHaveTextContent('label key "bad key"')
    expect(screen.getByRole('button', { name: 'Remove label bad key' })).toBeInTheDocument()
  })

  it('reads no runs while the environment is not ready', async () => {
    const f = mockFetch({
      'GET /api/ping': { body: { version: 'v1' } },
      'GET /api/projects': { body: [{ name: 'p', environments: [{ ...dev, phase: 'Creating', message: 'namespace being made' }] }] },
    })
    renderApp('/projects/p/dev?tab=runs')
    expect(await screen.findByText('Environment dev is not ready')).toBeInTheDocument()
    expect(f.callsTo('GET /api/runs')).toHaveLength(0)
  })
})
