import { act, cleanup, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { CostAnswer, EnvSummary, MachinesAnswer, ProjectSummary, QueueCostAnswer } from '../../lib/types'
import { renderApp } from '../../test/render'
import { FakeEventSource, mockFetch, type Route } from '../../test/server'

const dev: EnvSummary = { name: 'dev', namespace: 'p-dev', phase: 'Ready', message: '', appliedRevision: 3, nodeClass: 'small' }

const cost: CostAnswer = {
  currency: 'USD',
  from: '2026-12-19T12:00:00Z',
  to: '2026-12-20T12:00:00Z',
  step: '5m',
  groupBy: 'pipeline',
  series: [{ key: 'etl', buckets: [{ ts: '2026-12-20T11:00:00Z', amount: 3.25, machineSeconds: 3600, unpricedSeconds: 0 }] }],
  gaps: [],
  summary: { amount: 3.25, machineSeconds: 3600, unpricedSeconds: 0, atLeast: false, today: 2, todayAtLeast: false, burnPerHour: 1, burnFrom: null, burnTo: null },
}

const queues: QueueCostAnswer = {
  currency: 'USD',
  queues: [
    { environment: 'dev', queue: 'q1', spent: 0.01, machineSeconds: 600, unpricedSeconds: 0, atLeast: false, endedRuns: 5, meanPerRun: 0.001, waiting: 4, projected: 0.014 },
    { environment: 'dev', queue: 'q2', spent: 0.008, machineSeconds: 300, unpricedSeconds: 0, atLeast: false, endedRuns: 4, meanPerRun: null, waiting: null, projected: null },
  ],
}

const machines: MachinesAnswer = {
  currency: 'USD',
  from: '2026-12-19T12:00:00Z',
  to: '2026-12-20T12:00:00Z',
  groups: [
    {
      instanceType: 'e2-standard-4',
      spot: true,
      spotLabel: 'cloud.google.com/gke-spot=true',
      zone: 'europe-west1-b',
      machineGroup: 'spot-cpu',
      machines: 2,
      machineSeconds: 7200,
      unpricedSeconds: 0,
      amount: 0.062,
    },
    {
      instanceType: 'n2-standard-8',
      spot: false,
      spotLabel: '',
      zone: 'europe-west1-c',
      machineGroup: '',
      machines: 1,
      machineSeconds: 1800,
      unpricedSeconds: 1800,
      amount: 0,
    },
  ],
}

function routes(over: Record<string, Route> = {}) {
  return mockFetch({
    'GET /api/ping': { body: { version: 'v1' } },
    'GET /api/projects': { body: [{ name: 'p', environments: [dev] }] satisfies ProjectSummary[] },
    'GET /api/cost': { body: cost },
    'GET /api/cost/queues': { body: queues },
    'GET /api/cost/machines': { body: machines },
    ...over,
  })
}

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

const figure = (name: string) => screen.getByRole('group', { name })

describe('cost tab', () => {
  it('shows the three figures from the summary', async () => {
    routes()
    renderApp('/projects/p/dev?tab=cost')
    await screen.findByRole('group', { name: 'Spent' })
    expect(figure('Spent')).toHaveTextContent('3.25 USD')
    expect(figure('Burn rate')).toHaveTextContent('1.00 USD per hour')
    expect(figure('Today')).toHaveTextContent('2.00 USD')
    expect(screen.queryByText(/have no price/)).not.toBeInTheDocument()
  })

  it('says every money figure is an estimate', async () => {
    const user = userEvent.setup()
    routes()
    renderApp('/projects/p/dev?tab=cost')
    await screen.findByRole('group', { name: 'Spent' })
    await user.hover(within(figure('Spent')).getByText('3.25 USD'))
    expect(await screen.findByRole('tooltip')).toHaveTextContent('Estimate from the prices in Cluster settings')
  })

  it('shows a dash for an unknown burn rate, with why', async () => {
    const user = userEvent.setup()
    routes({ 'GET /api/cost': { body: { ...cost, summary: { ...cost.summary, burnPerHour: null } } } })
    renderApp('/projects/p/dev?tab=cost')
    await screen.findByRole('group', { name: 'Spent' })
    const burn = within(figure('Burn rate')).getByText('—')
    await user.hover(burn)
    expect(await screen.findByRole('tooltip')).toHaveTextContent('Not enough recent minutes recorded')
  })

  it('asks for the project over 24 hours split by pipeline, then as switched', async () => {
    const user = userEvent.setup()
    const f = routes()
    renderApp('/projects/p/dev?tab=cost')
    await screen.findByRole('group', { name: 'Spent' })
    const first = f.callsTo('GET /api/cost')[0].url.searchParams
    expect(first.get('project')).toBe('p')
    expect(first.get('environment')).toBeNull()
    expect(first.get('groupBy')).toBe('pipeline')
    expect(first.get('step')).toBe('5m')
    expect(Date.now() - Date.parse(first.get('from')!)).toBeGreaterThanOrEqual(24 * 3600_000)
    expect(f.callsTo('GET /api/cost/queues')[0].url.search).toBe('?project=p')
    expect(f.callsTo('GET /api/cost/machines')[0].url.searchParams.get('project')).toBe('p')
    expect(f.callsTo('GET /api/cost/machines')[0].url.searchParams.get('environment')).toBeNull()

    await user.click(screen.getByRole('button', { name: 'This environment' }))
    await waitFor(() => expect(f.callsTo('GET /api/cost').at(-1)!.url.searchParams.get('environment')).toBe('dev'))
    expect(f.callsTo('GET /api/cost/queues').at(-1)!.url.search).toBe('?project=p&environment=dev')
    await waitFor(() => expect(f.callsTo('GET /api/cost/machines').at(-1)!.url.searchParams.get('environment')).toBe('dev'))
    expect(f.callsTo('GET /api/cost/machines').at(-1)!.url.searchParams.get('project')).toBe('p')

    await user.click(screen.getByRole('button', { name: 'Queue' }))
    await waitFor(() => expect(f.callsTo('GET /api/cost').at(-1)!.url.searchParams.get('groupBy')).toBe('queue'))
    expect(f.callsTo('GET /api/cost').at(-1)!.url.searchParams.get('environment')).toBe('dev')

    await user.click(screen.getByRole('button', { name: '7d' }))
    await waitFor(() => expect(f.callsTo('GET /api/cost').at(-1)!.url.searchParams.get('step')).toBe('1h'))
    const last = f.callsTo('GET /api/cost/machines').at(-1)!.url.searchParams
    expect(Date.now() - Date.parse(last.get('from')!)).toBeGreaterThanOrEqual(7 * 24 * 3600_000)
  })

  it('notes the unpriced machine-hours, with a link to the prices, and marks the money at least', async () => {
    routes({ 'GET /api/cost': { body: { ...cost, summary: { ...cost.summary, unpricedSeconds: 14 * 3600, atLeast: true, todayAtLeast: true } } } })
    renderApp('/projects/p/dev?tab=cost')
    const note = await screen.findByText(/14 machine-hours have no price/)
    expect(note.closest('p')).toHaveTextContent('14 machine-hours have no price: set one in Cluster settings')
    expect(within(note.closest('p')!).getByRole('link', { name: 'Cluster settings' })).toHaveAttribute('href', '/cluster/prices')
    expect(figure('Spent')).toHaveTextContent('≥ 3.25 USD')
    expect(figure('Today')).toHaveTextContent('≥ 2.00 USD')
  })

  it("marks Today from today's own unpriced time, not the range's", async () => {
    routes({ 'GET /api/cost': { body: { ...cost, summary: { ...cost.summary, todayAtLeast: true } } } })
    renderApp('/projects/p/dev?tab=cost')
    await screen.findByRole('group', { name: 'Spent' })
    expect(figure('Spent')).toHaveTextContent(/^Spent3.25 USD$/)
    expect(figure('Today')).toHaveTextContent('≥ 2.00 USD')
  })

  it('says a range that was unpriced for minutes only in machine-minutes, never 0', async () => {
    routes({ 'GET /api/cost': { body: { ...cost, summary: { ...cost.summary, unpricedSeconds: 30, atLeast: true } } } })
    renderApp('/projects/p/dev?tab=cost')
    const note = await screen.findByText(/have no price/)
    expect(note.closest('p')).toHaveTextContent('0.5 machine-minutes have no price: set one in Cluster settings')
  })

  it("names the chart from the answer, not from the switch, while the next answer loads", async () => {
    const user = userEvent.setup()
    let release: () => void = () => {}
    const held = new Promise<void>((r) => (release = r))
    routes({
      'GET /api/cost': async (req) => {
        if (req.url.searchParams.get('groupBy') === 'queue') await held
        return { body: { ...cost, groupBy: req.url.searchParams.get('groupBy')! } }
      },
    })
    renderApp('/projects/p/dev?tab=cost')
    expect(await screen.findByRole('heading', { name: 'Cost by pipeline, per 5 minutes' })).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Queue' }))
    expect(screen.getByRole('heading', { name: 'Cost by pipeline, per 5 minutes' })).toBeInTheDocument()
    release()
    expect(await screen.findByRole('heading', { name: 'Cost by queue, per 5 minutes' })).toBeInTheDocument()
  })

  it('lists queues with the projection as about, and dashes where a figure is not known', async () => {
    routes()
    renderApp('/projects/p/dev?tab=cost')
    const table = await screen.findByRole('table', { name: 'Queues' })
    const q1 = within(table).getByRole('row', { name: /q1/ })
    expect(within(q1).getAllByRole('cell').map((c) => c.textContent)).toEqual(['q1', 'dev', '0.0100 USD', '0.0010 USD', '4', 'about 0.0140 USD'])
    const q2 = within(table).getByRole('row', { name: /q2/ })
    expect(within(q2).getAllByRole('cell').map((c) => c.textContent)).toEqual(['q2', 'dev', '0.0080 USD', '—', '—', '—'])
  })

  it('says no price for a queue whose time had no price at all, and at least for one in part', async () => {
    routes({
      'GET /api/cost/queues': {
        body: {
          currency: 'USD',
          queues: [
            { environment: 'dev', queue: 'q1', spent: 0, machineSeconds: 600, unpricedSeconds: 600, atLeast: true, endedRuns: 5, meanPerRun: 0, waiting: 4, projected: 0 },
            { environment: 'dev', queue: 'q2', spent: 0.008, machineSeconds: 300, unpricedSeconds: 60, atLeast: true, endedRuns: 4, meanPerRun: null, waiting: null, projected: null },
          ],
        } satisfies QueueCostAnswer,
      },
    })
    renderApp('/projects/p/dev?tab=cost')
    const table = await screen.findByRole('table', { name: 'Queues' })
    const q1 = within(table).getByRole('row', { name: /q1/ })
    expect(within(q1).getAllByRole('cell').map((c) => c.textContent)).toEqual(['q1', 'dev', 'no price', 'no price', '4', 'no price'])
    const q2 = within(table).getByRole('row', { name: /q2/ })
    expect(within(q2).getAllByRole('cell').map((c) => c.textContent)).toEqual(['q2', 'dev', '≥ 0.0080 USD', '—', '—', '—'])
  })

  it('lists the machines of the range with their price group', async () => {
    routes()
    renderApp('/projects/p/dev?tab=cost')
    const table = await screen.findByRole('table', { name: 'Machines' })
    const spot = within(table).getByRole('row', { name: /e2-standard-4/ })
    expect(within(spot).getAllByRole('cell').map((c) => c.textContent)).toEqual(['e2-standard-4', 'Spot', 'europe-west1-b', 'spot-cpu', '2', '2', '0.0620 USD'])
    const other = within(table).getByRole('row', { name: /n2-standard-8/ })
    expect(within(other).getAllByRole('cell').map((c) => c.textContent)).toEqual(['n2-standard-8', '—', 'europe-west1-c', 'no price', '1', '0.5', 'no price'])
    expect(screen.getByText("The machines this project's pods ran on in this range, with the project's share of their hours and cost.")).toBeInTheDocument()
  })

  it('explains a wholly unpriced amount in its tooltip', async () => {
    const user = userEvent.setup()
    routes()
    renderApp('/projects/p/dev?tab=cost')
    const table = await screen.findByRole('table', { name: 'Machines' })
    const other = within(table).getByRole('row', { name: /n2-standard-8/ })
    await user.hover(within(other).getAllByText('no price')[1])
    expect(await screen.findByRole('tooltip')).toHaveTextContent('These machines have no price in Cluster settings')
  })

  it('says no cost was recorded yet when there is none', async () => {
    routes({ 'GET /api/cost': { body: { ...cost, series: [], gaps: [], summary: { ...cost.summary, amount: 0, machineSeconds: 0, today: 0, burnPerHour: null } } } })
    renderApp('/projects/p/dev?tab=cost')
    expect(await screen.findByText('No cost recorded yet.')).toBeInTheDocument()
    expect(
      screen.getByText(
        'The operator records cost once a minute from the moment it may read machines; see Cluster settings → Prices and the cost guide if this stays empty.',
      ),
    ).toBeInTheDocument()
    expect(screen.queryByRole('group', { name: 'Spent' })).not.toBeInTheDocument()
  })

  it('says the run history is unavailable when the API answers 503', async () => {
    routes({ 'GET /api/cost': { status: 503, body: { error: 'run history unavailable' } } })
    renderApp('/projects/p/dev?tab=cost')
    expect(await screen.findByText(/Run history is unavailable; cost cannot be shown/)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Retry' })).toBeInTheDocument()
  })

  it('reads the cost again every 30 seconds', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const f = routes()
    renderApp('/projects/p/dev?tab=cost')
    await screen.findByRole('group', { name: 'Spent' })
    const n = f.callsTo('GET /api/cost').length
    await act(() => vi.advanceTimersByTimeAsync(30_000))
    expect(f.callsTo('GET /api/cost').length).toBe(n + 1)
    expect(f.callsTo('GET /api/cost/queues').length).toBe(2)
  })
})
