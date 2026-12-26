import { act, cleanup, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { CostAnswer, RunRow, RunsPage, RunStats } from '../lib/types'
import { renderApp } from '../test/render'
import { FakeEventSource, mockFetch, type Route } from '../test/server'

const row = (over: Partial<RunRow>): RunRow => ({
  uid: 'uid-1',
  name: 'etl-abc',
  project: 'p',
  environment: 'dev',
  pipeline: 'etl',
  phase: 'running',
  message: '',
  summary: '',
  startedBy: { via: 'console' },
  createdAt: '2026-12-14T10:00:00Z',
  startedAt: '2026-12-14T10:00:01Z',
  endedAt: null,
  nodes: 4,
  nodesDone: 1,
  bytes: 0,
  live: true,
  ...over,
})

const stats: RunStats = {
  running: 2,
  pending: 1,
  succeeded: 40,
  failed: 3,
  cancelled: 5,
  last24h: 12,
  last7d: 48,
  perDay: [
    { day: '2026-12-13', succeeded: 10, failed: 1, cancelled: 0 },
    { day: '2026-12-14', succeeded: 2, failed: 0, cancelled: 1 },
  ],
}

const cost: CostAnswer = {
  currency: 'USD',
  from: '2026-12-13T10:00:00Z',
  to: '2026-12-14T10:00:00Z',
  step: '1h',
  groupBy: 'project',
  series: [
    { key: 'small', buckets: [{ ts: '2026-12-14T09:00:00Z', amount: 0.5, machineSeconds: 600, unpricedSeconds: 0 }] },
    { key: 'overhead: idle', buckets: [{ ts: '2026-12-14T09:00:00Z', amount: 0.75, machineSeconds: 600, unpricedSeconds: 0 }] },
    { key: 'big', buckets: [{ ts: '2026-12-14T09:00:00Z', amount: 2, machineSeconds: 600, unpricedSeconds: 0 }] },
  ],
  gaps: [],
  summary: { amount: 3.25, machineSeconds: 1800, unpricedSeconds: 0, atLeast: false, today: 1.5, todayAtLeast: false, burnPerHour: 0.2, burnFrom: null, burnTo: null },
}

function routes(over: Record<string, Route> = {}) {
  return mockFetch({
    'GET /api/ping': { body: { version: 'v1' } },
    'GET /api/projects': { body: [] },
    'GET /api/run-stats': { body: stats },
    'GET /api/runs': { body: { runs: [row({})], next: '' } satisfies RunsPage },
    'GET /api/cost': { body: cost },
    ...over,
  })
}

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('dashboard', () => {
  it('shows the install stats and the 20 newest runs, each a link to its run', async () => {
    const f = routes()
    renderApp('/')
    const tiles = await screen.findByRole('region', { name: 'Run statistics' })
    expect(within(tiles).getByRole('group', { name: 'Succeeded' })).toHaveTextContent('40')
    expect(within(tiles).getByRole('group', { name: 'Last 7 d' })).toHaveTextContent('48')
    const link = await screen.findByRole('link', { name: /^etl-abc/ })
    expect(link).toHaveAttribute('href', '/projects/p/dev/runs/uid-1')
    expect(f.callsTo('GET /api/run-stats')[0].url.search).toBe('')
    expect(f.callsTo('GET /api/runs')[0].url.searchParams.get('limit')).toBe('20')
  })

  it('shows a cost card: burn rate, today, and each project and overhead line', async () => {
    const f = routes()
    renderApp('/')
    const card = await screen.findByRole('region', { name: 'Cost' })
    expect(await within(card).findByRole('group', { name: 'Burn rate' })).toHaveTextContent('0.2000 USD per hour')
    expect(within(card).getByRole('group', { name: 'Today' })).toHaveTextContent('1.50 USD')
    const rows = within(within(card).getByRole('table', { name: 'Cost by project (last 24 hours)' })).getAllByRole('row').slice(1)
    expect(rows.map((r) => r.textContent)).toEqual(['big2.00 USD', 'small0.5000 USD', 'overhead: idle0.7500 USD'])
    expect(f.callsTo('GET /api/cost')[0].url.searchParams.get('groupBy')).toBe('project')
    // The unit stays on the burn figure's line.
    expect(within(within(card).getByRole('group', { name: 'Burn rate' })).getByText('per hour').parentElement).toHaveClass('whitespace-nowrap')
  })

  it("marks the card's Today from today's own unpriced time, and says no price for a wholly unpriced line", async () => {
    routes({
      'GET /api/cost': {
        body: {
          ...cost,
          series: [...cost.series, { key: 'free', buckets: [{ ts: '2026-12-14T09:00:00Z', amount: 0, machineSeconds: 600, unpricedSeconds: 600 }] }],
          summary: { ...cost.summary, todayAtLeast: true },
        },
      },
    })
    renderApp('/')
    const card = await screen.findByRole('region', { name: 'Cost' })
    expect(await within(card).findByRole('group', { name: 'Today' })).toHaveTextContent('≥ 1.50 USD')
    expect(within(card).getByRole('group', { name: 'Burn rate' })).toHaveTextContent(/^Burn rate0.2000 USD per hour$/)
    const rows = within(within(card).getByRole('table', { name: 'Cost by project (last 24 hours)' })).getAllByRole('row').slice(1)
    expect(rows.map((r) => r.textContent)).toContain('freeno price')
  })

  it('says honestly when no cost was ever recorded', async () => {
    routes({ 'GET /api/cost': { body: { ...cost, series: [], gaps: [], summary: { ...cost.summary, amount: 0, machineSeconds: 0, today: 0, burnPerHour: null } } } })
    renderApp('/')
    const card = await screen.findByRole('region', { name: 'Cost' })
    expect(
      await within(card).findByText(
        'No cost recorded yet. The operator records cost once a minute from the moment it may read machines; see Cluster settings → Prices and the cost guide if this stays empty.',
      ),
    ).toBeInTheDocument()
  })

  it('shows the banner and the live rows when history is degraded', async () => {
    routes({
      'GET /api/run-stats': { body: { running: 1, pending: 0, succeeded: 0, failed: 0, cancelled: 0, last24h: 0, last7d: 0, perDay: [], degraded: true } },
      'GET /api/runs': { body: { runs: [row({ name: 'live-one' })], next: '', degraded: true } },
    })
    renderApp('/')
    expect(await screen.findByText(/Run history is unavailable/)).toBeInTheDocument()
    expect(await screen.findByRole('link', { name: /^live-one/ })).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    // History counts are not known: not shown as zero.
    const tiles = screen.getByRole('region', { name: 'Run statistics' })
    expect(within(tiles).getByRole('group', { name: 'Succeeded' })).toHaveTextContent('—')
    expect(within(tiles).getByRole('group', { name: 'Running' })).toHaveTextContent('1')
  })

  it('shows an error with retry when stats fail, and still the runs', async () => {
    const user = userEvent.setup()
    let fail = true
    const f = routes({
      'GET /api/run-stats': () => (fail ? { status: 502, body: { error: 'history broke' } } : { body: stats }),
    })
    renderApp('/')
    const alert = await screen.findByRole('alert')
    expect(alert).toHaveTextContent('history broke')
    expect(await screen.findByRole('link', { name: /^etl-abc/ })).toBeInTheDocument()
    fail = false
    await user.click(within(alert).getByRole('button', { name: 'Retry' }))
    await screen.findByRole('region', { name: 'Run statistics' })
    expect(f.callsTo('GET /api/run-stats')).toHaveLength(2)
  })

  it('shows an error with retry when the runs fail', async () => {
    routes({ 'GET /api/runs': { status: 500, body: { error: 'runs broke' } } })
    renderApp('/')
    expect(await screen.findByRole('alert')).toHaveTextContent('runs broke')
    expect(await screen.findByRole('region', { name: 'Run statistics' })).toBeInTheDocument()
  })

  it('says when there are no runs yet', async () => {
    routes({ 'GET /api/runs': { body: { runs: [], next: '' } } })
    renderApp('/')
    expect(await screen.findByText('No runs yet')).toBeInTheDocument()
  })

  it('says no live runs, not no runs, when history is degraded and nothing is live', async () => {
    routes({
      'GET /api/run-stats': { body: { running: 0, pending: 0, succeeded: 0, failed: 0, cancelled: 0, last24h: 0, last7d: 0, perDay: [], degraded: true } },
      'GET /api/runs': { body: { runs: [], next: '', degraded: true } },
    })
    renderApp('/')
    expect(await screen.findByText('No live runs')).toBeInTheDocument()
    expect(screen.getByText('The run history cannot be read; only live runs are shown.')).toBeInTheDocument()
    expect(screen.queryByText('No runs yet')).not.toBeInTheDocument()
  })

  it('reads the stats and runs again every 10 seconds', async () => {
    vi.useFakeTimers()
    const f = routes()
    renderApp('/')
    const tick = (ms: number) => act(() => vi.advanceTimersByTimeAsync(ms))
    await tick(0)
    await tick(0)
    expect(f.callsTo('GET /api/run-stats')).toHaveLength(1)
    expect(f.callsTo('GET /api/runs')).toHaveLength(1)
    await tick(10_000)
    expect(f.callsTo('GET /api/run-stats')).toHaveLength(2)
    expect(f.callsTo('GET /api/runs')).toHaveLength(2)
  })

  it('renders a run message as text, one line, with the whole in its title', async () => {
    const msg = '<img src=x onerror=alert(1)> node a failed\nsecond line'
    routes({ 'GET /api/runs': { body: { runs: [row({ message: msg, startedBy: { via: 'queue', queue: 'jobs', item: 'k1' } })], next: '' } } })
    const { container } = renderApp('/')
    await screen.findByRole('link', { name: /^etl-abc/ })
    expect(container.querySelector('img')).toBeNull()
    const cell = screen.getByTitle(msg, { normalizer: (s) => s })
    expect(cell).toHaveTextContent('<img src=x onerror=alert(1)> node a failed')
    expect(screen.getByText('queue')).toBeInTheDocument()
    expect(screen.getByText('jobs / k1')).toBeInTheDocument()
    expect(screen.getByText('1/4')).toBeInTheDocument()
    await waitFor(() => expect(screen.getByLabelText('Live')).toBeInTheDocument())
  })
})
