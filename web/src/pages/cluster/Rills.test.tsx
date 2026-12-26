import { cleanup, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Registry, RillSummary } from '../../lib/types'
import { location, renderApp } from '../../test/render'
import { FakeEventSource, mockFetch, type Route } from '../../test/server'

const pub: Registry = { name: 'pub', url: 'ghcr.io/runnel-stream', repositories: [], hidden: [], private: false, insecure: false }
const lab: Registry = { name: 'lab', url: '10.0.0.5:5000/team', repositories: [], hidden: [], private: true, insecure: true }

const csv: RillSummary = {
  name: 'csv',
  registry: 'pub',
  title: 'CSV reader',
  description: 'Reads comma-separated files',
  category: 'source',
  versions: ['v1.0.0', 'v1.2.0'],
  needs: [{ kind: 'gcp' }],
  network: true,
  ports: [
    { version: 'v1.0.0', input: null, outputs: [], dynamicOutputs: true, hasConfigSchema: false },
    { version: 'v1.2.0', input: null, outputs: [{ name: 'rows', mediaType: '' }], dynamicOutputs: false, hasConfigSchema: true },
  ],
}
const upper: RillSummary = {
  name: 'upper',
  registry: 'lab',
  title: 'Uppercase',
  description: 'Turns text into capitals',
  category: 'transform',
  versions: ['1.0.0'],
  needs: [{ kind: 'aws' }, { kind: 'static', name: 'token' }],
  network: false,
  ports: [{ version: '1.0.0', input: { mediaType: 'text/plain' }, outputs: [{ name: 'out', mediaType: 'text/plain' }], dynamicOutputs: false, hasConfigSchema: false }],
}
const jsonSink: RillSummary = {
  name: 'json-sink',
  registry: 'pub',
  title: 'JSON writer',
  description: 'Writes objects as JSON lines',
  category: 'sink',
  versions: ['0.3.1'],
  needs: [],
  network: false,
  ports: [{ version: '0.3.1', input: { mediaType: 'application/json' }, outputs: [], dynamicOutputs: false, hasConfigSchema: false }],
}

function routes(over: Record<string, Route> = {}) {
  return mockFetch({
    'GET /api/ping': { body: { version: 'v1' } },
    'GET /api/projects': { body: [] },
    'GET /api/rills': { body: [csv, jsonSink, upper] },
    'GET /api/registries': { body: [lab, pub] },
    ...over,
  })
}

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

async function row(name: string) {
  const main = screen.getByRole('main')
  return (await within(main).findByText(name, { selector: 'td *' })).closest('tr')!
}

function rowNames() {
  const body = within(screen.getByRole('main')).getAllByRole('rowgroup')[1]
  return within(body)
    .queryAllByRole('row')
    .map((r) => within(r).getAllByRole('cell')[0].firstElementChild?.textContent)
}

describe('rills tab', () => {
  it('lists rills with category, latest version, version count, registry and needs', async () => {
    routes()
    renderApp('/cluster/rills')
    const c = within(await row('csv')).getAllByRole('cell')
    expect(c[0]).toHaveTextContent('CSV reader')
    expect(c[1]).toHaveTextContent('source')
    expect(c[2]).toHaveTextContent('v1.2.0')
    expect(c[3]).toHaveTextContent('2')
    expect(c[4]).toHaveTextContent('pub')
    expect(c[5]).toHaveTextContent('gcp')
    expect(within(c[5]).getByText('network')).toBeInTheDocument()

    const u = within(await row('upper')).getAllByRole('cell')
    expect(u[0]).toHaveTextContent('Uppercase')
    expect(u[1]).toHaveTextContent('transform')
    expect(u[2]).toHaveTextContent('1.0.0')
    expect(u[3]).toHaveTextContent('1')
    expect(u[4]).toHaveTextContent('lab')
    expect(u[5]).toHaveTextContent('aws, static')
    expect(within(u[5]).queryByText('network')).not.toBeInTheDocument()

    const j = within(await row('json-sink')).getAllByRole('cell')
    expect(j[1]).toHaveTextContent('sink')
    expect(j[2]).toHaveTextContent('0.3.1')
    expect(within(j[5]).queryByText('network')).not.toBeInTheDocument()
    expect(rowNames()).toEqual(['csv', 'json-sink', 'upper'])
  })

  it('filters by search text and by category', async () => {
    const user = userEvent.setup()
    routes()
    renderApp('/cluster/rills')
    await row('csv')
    const main = screen.getByRole('main')
    const search = within(main).getByPlaceholderText('Search rills…')

    // By name, title and description, in any case.
    await user.type(search, 'UPP')
    expect(rowNames()).toEqual(['upper'])
    await user.clear(search)
    await user.type(search, 'json writer')
    expect(rowNames()).toEqual(['json-sink'])
    await user.clear(search)
    await user.type(search, 'COMMA-separated')
    expect(rowNames()).toEqual(['csv'])
    await user.clear(search)
    await user.type(search, 'nothing like it')
    expect(within(main).getByText('No rills match.')).toBeInTheDocument()
    await user.clear(search)
    expect(rowNames()).toEqual(['csv', 'json-sink', 'upper'])

    // By category, with All pressed at first.
    expect(within(main).getByRole('button', { name: 'All' })).toHaveAttribute('aria-pressed', 'true')
    await user.click(within(main).getByRole('button', { name: 'Sink' }))
    expect(within(main).getByRole('button', { name: 'Sink' })).toHaveAttribute('aria-pressed', 'true')
    expect(within(main).getByRole('button', { name: 'All' })).toHaveAttribute('aria-pressed', 'false')
    expect(rowNames()).toEqual(['json-sink'])
    await user.click(within(main).getByRole('button', { name: 'Transform' }))
    expect(rowNames()).toEqual(['upper'])
    await user.click(within(main).getByRole('button', { name: 'Source' }))
    expect(rowNames()).toEqual(['csv'])
    // Both filters at once.
    await user.type(search, 'upper')
    expect(within(main).getByText('No rills match.')).toBeInTheDocument()
    await user.click(within(main).getByRole('button', { name: 'All' }))
    expect(rowNames()).toEqual(['upper'])
  })

  it('shows the empty state, with Install from registry only when a registry exists', async () => {
    const user = userEvent.setup()
    routes({ 'GET /api/rills': { body: [] }, 'GET /api/registries': { body: [] } })
    renderApp('/cluster/rills')
    let main = screen.getByRole('main')
    expect(await within(main).findByText('No rills installed')).toBeInTheDocument()
    expect(within(main).getByText('Scan a registry to find and install rills.')).toBeInTheDocument()
    const link = await within(main).findByRole('link', { name: 'Add a registry' })
    expect(within(main).queryByRole('button', { name: 'Install from registry' })).not.toBeInTheDocument()
    await user.click(link)
    expect(location()).toBe('/cluster/registries')
    cleanup()

    routes({ 'GET /api/rills': { body: [] } })
    renderApp('/cluster/rills')
    main = screen.getByRole('main')
    expect(await within(main).findByText('No rills installed')).toBeInTheDocument()
    expect(await within(main).findByRole('button', { name: 'Install from registry' })).toBeInTheDocument()
    expect(within(main).queryByRole('link', { name: 'Add a registry' })).not.toBeInTheDocument()
  })

  it('says registries cannot be read when their list fails, without offering to add one', async () => {
    const user = userEvent.setup()
    routes({ 'GET /api/rills': { body: [] }, 'GET /api/registries': { status: 500, body: { error: 'boom' } } })
    renderApp('/cluster/rills')
    let main = screen.getByRole('main')
    expect(await within(main).findByText('No rills installed')).toBeInTheDocument()
    await user.click(await within(main).findByRole('button', { name: 'Install from registry' }))
    const item = await screen.findByRole('menuitem', { name: 'Registries cannot be read' })
    expect(item).toHaveAttribute('aria-disabled', 'true')
    expect(screen.queryByText('Add a registry first')).not.toBeInTheDocument()
    expect(within(main).queryByRole('link', { name: 'Add a registry' })).not.toBeInTheDocument()
    cleanup()

    routes({ 'GET /api/registries': { status: 500, body: { error: 'boom' } } })
    renderApp('/cluster/rills')
    main = screen.getByRole('main')
    await row('csv')
    await user.click(within(main).getByRole('button', { name: 'Install from registry' }))
    expect(await screen.findByRole('menuitem', { name: 'Registries cannot be read' })).toHaveAttribute('aria-disabled', 'true')
    expect(screen.queryByText('Add a registry first')).not.toBeInTheDocument()
  })

  it('opens the scan dialog for the chosen registry', async () => {
    const user = userEvent.setup()
    const f = routes({ 'POST /api/registries/lab/scan': { stream: ['event: result\ndata: {"registry":"lab","candidates":[]}\n\n'] } })
    renderApp('/cluster/rills')
    await row('csv')
    await user.click(within(screen.getByRole('main')).getByRole('button', { name: 'Install from registry' }))
    expect(await screen.findByRole('menuitem', { name: 'pub' })).toBeInTheDocument()
    await user.click(screen.getByRole('menuitem', { name: 'lab' }))
    const dialog = await screen.findByRole('dialog', { name: 'Scan: lab' })
    expect(await within(dialog).findByText('No images found in this registry.')).toBeInTheDocument()
    expect(f.callsTo('POST /api/registries/lab/scan')).toHaveLength(1)
    expect(f.callsTo('POST /api/registries/pub/scan')).toHaveLength(0)
    await user.click(within(dialog).getByRole('button', { name: 'Close' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
  })
})
