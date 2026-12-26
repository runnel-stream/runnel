import { cleanup, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { CostAnswer, MachinesAnswer, PriceList } from '../../lib/types'
import { renderApp } from '../../test/render'
import { FakeEventSource, mockFetch, type MockRequest, type Route } from '../../test/server'

const list: PriceList = {
  currency: 'USD',
  machines: [
    { name: 'spot-cpu', nodeSelector: { 'cloud.google.com/gke-spot': 'true' }, perHour: '0.031' },
    { name: 'general', nodeSelector: { 'cloud.google.com/gke-nodepool': 'pool-2' }, perHour: '0.017', shared: true },
  ],
  revision: '412',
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
      spot: true,
      spotLabel: 'cloud.google.com/gke-spot=true',
      zone: 'europe-west1-c',
      machineGroup: '',
      machines: 1,
      machineSeconds: 1800,
      unpricedSeconds: 1800,
      amount: 0,
    },
  ],
}

const b = (amount: number, machineSeconds: number) => [{ ts: '2026-12-20T11:00:00Z', amount, machineSeconds, unpricedSeconds: 0 }]

const lines: CostAnswer = {
  currency: 'USD',
  from: '2026-12-19T12:00:00Z',
  to: '2026-12-20T12:00:00Z',
  step: '1h',
  groupBy: 'line',
  series: [
    { key: 'project', buckets: b(1.5, 3600) },
    { key: 'idle', buckets: b(0.5, 1800) },
    { key: 'system', buckets: b(0.25, 900) },
  ],
  gaps: [],
  summary: { amount: 2.25, machineSeconds: 6300, unpricedSeconds: 0, atLeast: false, today: 1, todayAtLeast: false, burnPerHour: 0.1, burnFrom: null, burnTo: null },
}

function routes(over: Record<string, Route> = {}) {
  const puts: MockRequest[] = []
  const f = mockFetch({
    'GET /api/ping': { body: { version: 'v1' } },
    'GET /api/projects': { body: [] },
    'GET /api/pricelist': { body: list },
    'GET /api/cost/machines': { body: machines },
    'GET /api/cost': { body: lines },
    'PUT /api/pricelist': (req) => {
      puts.push(req)
      const body = JSON.parse(req.body!) as Omit<PriceList, 'revision'>
      return { body: { ...body, revision: '413' } }
    },
    ...over,
  })
  return { f, puts }
}

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

const sent = (req: MockRequest) => JSON.parse(req.body!) as Omit<PriceList, 'revision'>

async function priceTable() {
  return screen.findByRole('table', { name: 'Price list' })
}

describe('prices tab', () => {
  it('is a tab of cluster settings, after node classes', async () => {
    routes()
    renderApp('/cluster/prices')
    const tabs = screen.getByRole('tablist', { name: 'Cluster sections' })
    const names = within(tabs).getAllByRole('tab').map((t) => t.textContent)
    expect(names.indexOf('Prices')).toBe(names.indexOf('Node classes') + 1)
    await priceTable()
  })

  it('lists the entries in order, with their selectors, prices and whether shared', async () => {
    routes()
    renderApp('/cluster/prices')
    const table = await priceTable()
    const rows = within(table).getAllByRole('row').slice(1)
    expect(within(rows[0]).getAllByRole('cell').slice(0, 5).map((c) => c.textContent)).toEqual(['1', 'spot-cpu', 'cloud.google.com/gke-spot=true', '0.031', 'No'])
    expect(within(rows[1]).getAllByRole('cell').slice(0, 5).map((c) => c.textContent)).toEqual(['2', 'general', 'cloud.google.com/gke-nodepool=pool-2', '0.017', 'Yes'])
    expect(screen.getByLabelText('Currency')).toHaveValue('USD')
  })

  it('saves an edit with If-Match and the whole list', async () => {
    const user = userEvent.setup()
    const { puts } = routes()
    renderApp('/cluster/prices')
    await priceTable()
    await user.click(screen.getByRole('button', { name: 'Edit general' }))
    const dialog = await screen.findByRole('dialog')
    const perHour = within(dialog).getByLabelText('Per hour')
    await user.clear(perHour)
    await user.type(perHour, '0.02')
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(puts).toHaveLength(1))
    expect(puts[0].headers.get('If-Match')).toBe('"412"')
    expect(sent(puts[0])).toEqual({
      currency: 'USD',
      machines: [list.machines[0], { ...list.machines[1], perHour: '0.02' }],
    })
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
  })

  it('refuses a price the CRD would refuse, without sending it', async () => {
    const user = userEvent.setup()
    const { puts } = routes()
    renderApp('/cluster/prices')
    await priceTable()
    await user.click(screen.getByRole('button', { name: 'Edit general' }))
    const dialog = await screen.findByRole('dialog')
    const perHour = within(dialog).getByLabelText('Per hour')
    await user.clear(perHour)
    await user.type(perHour, '1.1234567')
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    expect(within(dialog).getByText(/at most 6 decimals/)).toBeInTheDocument()
    expect(puts).toHaveLength(0)
  })

  it('pre-fills a new entry from a machine group without a price', async () => {
    const user = userEvent.setup()
    const { puts } = routes()
    renderApp('/cluster/prices')
    const seen = await screen.findByRole('table', { name: 'Machines seen (last 24 hours)' })
    const priced = within(seen).getByRole('row', { name: /e2-standard-4/ })
    expect(within(priced).queryByRole('button', { name: /Set price/ })).not.toBeInTheDocument()
    await user.click(within(seen).getByRole('button', { name: 'Set price for n2-standard-8' }))
    const dialog = await screen.findByRole('dialog')
    expect(within(dialog).getByLabelText('Name')).toHaveValue('n2-standard-8-spot')
    expect(within(dialog).getByLabelText('Label key 1')).toHaveValue('node.kubernetes.io/instance-type')
    expect(within(dialog).getByLabelText('Label value 1')).toHaveValue('n2-standard-8')
    expect(within(dialog).getByLabelText('Label key 2')).toHaveValue('cloud.google.com/gke-spot')
    expect(within(dialog).getByLabelText('Label value 2')).toHaveValue('true')
    await user.type(within(dialog).getByLabelText('Per hour'), '0.09')
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(puts).toHaveLength(1))
    expect(sent(puts[0]).machines[2]).toEqual({
      name: 'n2-standard-8-spot',
      nodeSelector: { 'node.kubernetes.io/instance-type': 'n2-standard-8', 'cloud.google.com/gke-spot': 'true' },
      perHour: '0.09',
    })
  })

  it("shows the API server's message beside the form on a 422", async () => {
    const user = userEvent.setup()
    const msg = 'PriceList.runnel.stream "default" is invalid: spec.machines[1].perHour: Invalid value: "9": should match'
    routes({ 'PUT /api/pricelist': { status: 422, body: { error: msg } } })
    renderApp('/cluster/prices')
    await priceTable()
    await user.click(screen.getByRole('button', { name: 'Edit general' }))
    const dialog = await screen.findByRole('dialog')
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent(msg)
  })

  it('says the list changed on a 412, and reloads it on asking', async () => {
    const user = userEvent.setup()
    const { f } = routes({ 'PUT /api/pricelist': { status: 412, body: { error: 'the price list was changed since it was read', revision: '420' } } })
    renderApp('/cluster/prices')
    await priceTable()
    await user.click(screen.getByRole('button', { name: 'Edit general' }))
    const dialog = await screen.findByRole('dialog')
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    const alert = await within(dialog).findByRole('alert')
    expect(alert).toHaveTextContent('The price list changed since you opened it. Reload and try again.')
    const before = f.callsTo('GET /api/pricelist').length
    await user.click(within(alert).getByRole('button', { name: 'Reload' }))
    await waitFor(() => expect(f.callsTo('GET /api/pricelist').length).toBe(before + 1))
  })

  it('moves an entry down, saving the new order', async () => {
    const user = userEvent.setup()
    const { puts } = routes()
    renderApp('/cluster/prices')
    await priceTable()
    expect(screen.getByRole('button', { name: 'Move spot-cpu up' })).toBeDisabled()
    await user.click(screen.getByRole('button', { name: 'Move spot-cpu down' }))
    await waitFor(() => expect(puts).toHaveLength(1))
    expect(sent(puts[0]).machines.map((m) => m.name)).toEqual(['general', 'spot-cpu'])
    expect(puts[0].headers.get('If-Match')).toBe('"412"')
  })

  it('removes an entry after asking', async () => {
    const user = userEvent.setup()
    const { puts } = routes()
    renderApp('/cluster/prices')
    await priceTable()
    await user.click(screen.getByRole('button', { name: 'Remove spot-cpu' }))
    const dialog = await screen.findByRole('dialog')
    expect(puts).toHaveLength(0)
    await user.click(within(dialog).getByRole('button', { name: 'Remove' }))
    await waitFor(() => expect(puts).toHaveLength(1))
    expect(sent(puts[0]).machines.map((m) => m.name)).toEqual(['general'])
  })

  it('creates the list without If-Match when there is none yet', async () => {
    const user = userEvent.setup()
    const { puts } = routes({ 'GET /api/pricelist': { body: { currency: '', machines: [], revision: '' } } })
    renderApp('/cluster/prices')
    await user.click(await screen.findByRole('button', { name: 'Add price' }))
    const dialog = await screen.findByRole('dialog')
    await user.type(within(dialog).getByLabelText('Name'), 'general')
    await user.type(within(dialog).getByLabelText('Label key 1'), 'pool')
    await user.type(within(dialog).getByLabelText('Label value 1'), 'a')
    await user.type(within(dialog).getByLabelText('Per hour'), '1')
    await user.click(within(dialog).getByRole('switch', { name: 'Shared' }))
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(puts).toHaveLength(1))
    expect(puts[0].headers.get('If-Match')).toBeNull()
    expect(sent(puts[0])).toEqual({ currency: 'USD', machines: [{ name: 'general', nodeSelector: { pool: 'a' }, perHour: '1', shared: true }] })
  })

  it("shows the cluster's cost by line for the last day", async () => {
    const { f } = routes()
    renderApp('/cluster/prices')
    const table = await screen.findByRole('table', { name: 'Cost by line (last 24 hours)' })
    const rows = within(table).getAllByRole('row').slice(1)
    expect(rows.map((r) => within(r).getAllByRole('cell').map((c) => c.textContent))).toEqual([
      ['Projects', '1.50 USD', '1'],
      ['System', '0.2500 USD', '0.25'],
      ['Idle', '0.5000 USD', '0.5'],
    ])
    expect(f.callsTo('GET /api/cost')[0].url.searchParams.get('groupBy')).toBe('line')
    // Idle said as the meter counts it.
    expect(
      screen.getByText(
        "Projects is their runs' pods' share of the machines they ran on, the unreserved part of a machine included; system is Runnel's own pods' share, likewise; idle is the whole time of a machine kept for Runnel that no Runnel pod ran on. On a shared machine each pod pays only for what it reserved, and nothing is idle.",
      ),
    ).toBeInTheDocument()
    expect(screen.queryByText(/no pod reserved/)).not.toBeInTheDocument()
  })

  it('says no price on a line whose time had no price at all', async () => {
    routes({
      'GET /api/cost': {
        body: { ...lines, series: [...lines.series.filter((s) => s.key !== 'idle'), { key: 'idle', buckets: [{ ts: '2026-12-20T11:00:00Z', amount: 0, machineSeconds: 1800, unpricedSeconds: 1800 }] }] },
      },
    })
    renderApp('/cluster/prices')
    const table = await screen.findByRole('table', { name: 'Cost by line (last 24 hours)' })
    const idle = within(table).getByRole('row', { name: /Idle/ })
    expect(within(idle).getAllByRole('cell').map((c) => c.textContent)).toEqual(['Idle', 'no price', '0.5'])
  })

  it('asks the whole cluster for the machines seen', async () => {
    const { f } = routes()
    renderApp('/cluster/prices')
    await screen.findByRole('table', { name: 'Machines seen (last 24 hours)' })
    const q = f.callsTo('GET /api/cost/machines')[0].url.searchParams
    expect(q.get('project')).toBeNull()
    expect(q.get('environment')).toBeNull()
  })

  it('stops offering Set price once an entry of the list prices the group, from the next minute', async () => {
    const priced: PriceList = {
      ...list,
      machines: [
        ...list.machines,
        { name: 'n2-standard-8-spot', nodeSelector: { 'node.kubernetes.io/instance-type': 'n2-standard-8', 'cloud.google.com/gke-spot': 'true' }, perHour: '0.09' },
      ],
    }
    routes({ 'GET /api/pricelist': { body: priced } })
    renderApp('/cluster/prices')
    const seen = await screen.findByRole('table', { name: 'Machines seen (last 24 hours)' })
    const row = within(seen).getByRole('row', { name: /n2-standard-8/ })
    expect(within(row).queryByRole('button', { name: /Set price/ })).not.toBeInTheDocument()
    expect(row).toHaveTextContent('priced from the next minute')
  })
})
