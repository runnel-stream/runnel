import { cleanup, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Registry, RillDetail, RillSummary } from '../../lib/types'
import { renderApp } from '../../test/render'
import { FakeEventSource, mockFetch, type Route } from '../../test/server'

const pub: Registry = { name: 'pub', url: 'ghcr.io/runnel-stream', repositories: [], hidden: [], private: false, insecure: false }

const csv: RillSummary = {
  name: 'csv',
  registry: 'pub',
  title: 'CSV reader',
  description: 'Reads comma-separated files',
  category: 'source',
  versions: ['v1.0.0', 'v1.1.0', 'v1.2.0'],
  needs: [{ kind: 'gcp' }],
  network: true,
  ports: [
    { version: 'v1.0.0', input: null, outputs: [], dynamicOutputs: true, hasConfigSchema: false },
    { version: 'v1.1.0', input: null, outputs: [], dynamicOutputs: true, hasConfigSchema: false },
    { version: 'v1.2.0', input: null, outputs: [{ name: 'rows', mediaType: '' }], dynamicOutputs: false, hasConfigSchema: true },
  ],
}
const upper: RillSummary = {
  name: 'upper',
  registry: 'pub',
  title: 'Uppercase',
  description: 'Turns text into capitals',
  category: 'transform',
  versions: ['1.0.0'],
  needs: [],
  network: false,
  ports: [{ version: '1.0.0', input: { mediaType: 'text/plain' }, outputs: [{ name: 'out', mediaType: 'text/plain' }], dynamicOutputs: false, hasConfigSchema: false }],
}

const csv12: RillDetail = {
  name: 'csv',
  registry: 'pub',
  version: 'v1.2.0',
  image: 'ghcr.io/runnel-stream/csv@sha256:aa12',
  installed: '2026-12-01T10:00:00Z',
  descriptor: {
    name: 'csv',
    version: 'v1.2.0',
    category: 'source',
    title: 'CSV reader',
    outputs: ['rows', { name: 'errors', mediaType: 'application/x-ndjson' }],
    needs: [
      { kind: 'gcp', name: 'reader', optional: true, scopes: ['cloud-platform.read-only', 'devstorage.read_only'] },
      { kind: 'aws', permissions: { actions: ['s3:GetObject'], resources: ['arn:aws:s3:::bucket/*'] } },
    ],
    network: true,
    configSchema: { type: 'object', properties: { delimiter: { type: 'string' } } },
  },
  usedBy: ['team-a-dev/ingest', 'team-b-prod/daily'],
}
const csv10: RillDetail = {
  name: 'csv',
  registry: 'pub',
  version: 'v1.0.0',
  image: 'ghcr.io/runnel-stream/csv@sha256:aa10',
  installed: '2026-11-01T10:00:00Z',
  descriptor: { name: 'csv', version: 'v1.0.0', category: 'source', dynamicOutputs: true },
  usedBy: [],
}
const csv11: RillDetail = { ...csv10, version: 'v1.1.0', image: 'ghcr.io/runnel-stream/csv@sha256:aa11', descriptor: { ...csv10.descriptor, version: 'v1.1.0' } }
const upper1: RillDetail = {
  name: 'upper',
  registry: 'pub',
  version: '1.0.0',
  image: 'ghcr.io/runnel-stream/upper@sha256:bb',
  installed: '2026-11-02T10:00:00Z',
  descriptor: {
    name: 'upper',
    version: '1.0.0',
    category: 'transform',
    input: { mediaType: 'text/plain' },
    outputs: [{ name: 'out', mediaType: 'text/plain' }],
    docs: '# Upper\n\n<img src=x onerror="alert(1)">\n<b>bold</b>',
  },
  usedBy: [],
}

function routes(over: Record<string, Route> = {}) {
  return mockFetch({
    'GET /api/ping': { body: { version: 'v1' } },
    'GET /api/projects': { body: [] },
    'GET /api/rills': { body: [csv, upper] },
    'GET /api/registries': { body: [pub] },
    'GET /api/rills/csv/v1.2.0': { body: csv12 },
    'GET /api/rills/csv/v1.1.0': { body: csv11 },
    'GET /api/rills/csv/v1.0.0': { body: csv10 },
    'GET /api/rills/upper/1.0.0': { body: upper1 },
    ...over,
  })
}

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

async function open(name: string, title: string) {
  const user = userEvent.setup()
  renderApp('/cluster/rills')
  const main = screen.getByRole('main')
  await user.click(await within(main).findByText(name, { selector: 'td *' }))
  return { user, dialog: await screen.findByRole('dialog', { name: title }) }
}

function section(dialog: HTMLElement, name: string) {
  return within(dialog).getByRole('region', { name })
}

describe('rill dialog', () => {
  it('the dialog loads the newest version and shows ports, needs, network, config schema and used-by', async () => {
    const api = routes()
    const fetched = () => api.calls.length
    const { dialog } = await open('csv', 'CSV reader')
    expect(within(dialog).getByRole('combobox', { name: 'Version' })).toHaveTextContent('v1.2.0')
    expect(await within(dialog).findByText('ghcr.io/runnel-stream/csv@sha256:aa12')).toHaveClass('font-mono')
    expect(within(dialog).getByText('source')).toBeInTheDocument()
    expect(within(dialog).getByText('from pub')).toBeInTheDocument()

    const ports = section(dialog, 'Ports')
    expect(ports).toHaveTextContent('none (a source)')
    expect(within(ports).getByText('rows')).toBeInTheDocument()
    expect(within(ports).getByText('errors')).toBeInTheDocument()
    expect(within(ports).getByText('application/x-ndjson')).toBeInTheDocument()
    expect(ports).not.toHaveTextContent('dynamic outputs')

    const needs = section(dialog, 'Needs')
    expect(needs).toHaveTextContent('gcp reader (optional)')
    expect(needs).toHaveTextContent('scopes: cloud-platform.read-only, devstorage.read_only')
    expect(needs).toHaveTextContent('aws')
    expect(needs).toHaveTextContent('actions: s3:GetObject')
    expect(needs).toHaveTextContent('resources: arn:aws:s3:::bucket/*')

    expect(section(dialog, 'Network')).toHaveTextContent('May reach the network')
    // The schema is shown as the form it draws: a preview, saved nowhere.
    const config = section(dialog, 'Config schema')
    const before = fetched()
    const field = within(config).getByLabelText('delimiter')
    expect(field).toBeEnabled()
    await userEvent.setup().type(field, ';')
    expect(field).toHaveValue(';')
    expect(within(config).getByText('A preview of the form this schema draws. Nothing typed here is saved.')).toBeInTheDocument()
    expect(fetched()).toBe(before)
    // And as it is written, on Schema.
    await userEvent.setup().click(within(config).getByRole('button', { name: 'Schema' }))
    const schema = within(config).getByLabelText('Config schema')
    expect(JSON.parse((schema as HTMLTextAreaElement).value)).toEqual(csv12.descriptor.configSchema)

    const used = section(dialog, 'Used by')
    expect(within(used).getByText('team-a-dev/ingest')).toBeInTheDocument()
    expect(within(used).getByText('team-b-prod/daily')).toBeInTheDocument()
    expect(within(dialog).queryByRole('region', { name: 'Documentation' })).not.toBeInTheDocument()
  })

  it('switching the version loads that version', async () => {
    const f = routes()
    const user = userEvent.setup()
    renderApp('/cluster/rills')
    await user.click(await within(screen.getByRole('main')).findByText('csv', { selector: 'td *' }))
    const dialog = await screen.findByRole('dialog', { name: 'CSV reader' })
    await within(dialog).findByText('ghcr.io/runnel-stream/csv@sha256:aa12')
    await user.click(within(dialog).getByRole('combobox', { name: 'Version' }))
    // Newest first.
    expect((await screen.findAllByRole('option')).map((o) => o.textContent)).toEqual(['v1.2.0', 'v1.1.0', 'v1.0.0'])
    await user.click(screen.getByRole('option', { name: 'v1.0.0' }))
    expect(await within(dialog).findByText('ghcr.io/runnel-stream/csv@sha256:aa10')).toBeInTheDocument()
    expect(f.callsTo('GET /api/rills/csv/v1.0.0')).toHaveLength(1)
    expect(section(dialog, 'Ports')).toHaveTextContent('dynamic outputs')
    expect(section(dialog, 'Needs')).toHaveTextContent('None')
    expect(section(dialog, 'Network')).toHaveTextContent('No network')
    expect(section(dialog, 'Config schema')).toHaveTextContent('No config')
    expect(section(dialog, 'Used by')).toHaveTextContent('Not used by any pipeline')
  })

  it('shows docs that hold markup as plain text', async () => {
    routes()
    const { dialog } = await open('upper', 'Uppercase')
    const docs = await within(dialog).findByRole('region', { name: 'Documentation' })
    expect(section(dialog, 'Ports')).toHaveTextContent('text/plain')
    const pre = docs.querySelector('pre')!
    expect(pre.textContent).toBe(upper1.descriptor.docs)
    expect(pre).toHaveClass('whitespace-pre-wrap')
    expect(dialog.querySelector('img')).toBeNull()
    expect(dialog.querySelector('b')).toBeNull()
    expect(dialog.querySelector('h1')).toBeNull()
  })

  it('a refused delete names the pipelines and keeps the version', async () => {
    const refusal = 'rill csv@v1.2.0 is in use by team-a-dev/ingest: change those Pipelines to another version first'
    const f = routes({ 'DELETE /api/rills/csv/v1.2.0': { status: 409, body: { error: refusal, users: ['team-a-dev/ingest'] } } })
    const { user, dialog } = await open('csv', 'CSV reader')
    await within(dialog).findByText('ghcr.io/runnel-stream/csv@sha256:aa12')
    await user.click(within(dialog).getByRole('button', { name: 'Delete this version' }))
    const confirm = await screen.findByRole('dialog', { name: 'Delete csv@v1.2.0?' })
    expect(within(confirm).getByText('Pipelines cannot use a version that is not installed.')).toBeInTheDocument()
    await user.click(within(confirm).getByRole('button', { name: 'Delete' }))
    expect(await within(confirm).findByRole('alert')).toHaveTextContent('team-a-dev/ingest')
    expect(f.callsTo('DELETE /api/rills/csv/v1.2.0')).toHaveLength(1)
    expect(screen.getByRole('dialog', { name: 'Delete csv@v1.2.0?' })).toBeInTheDocument()
    // The rill dialog still shows the version.
    await user.click(within(confirm).getByRole('button', { name: 'Cancel' }))
    await waitFor(() => expect(screen.queryByRole('dialog', { name: 'Delete csv@v1.2.0?' })).not.toBeInTheDocument())
    const still = screen.getByRole('dialog', { name: 'CSV reader' })
    expect(within(still).getByRole('combobox', { name: 'Version' })).toHaveTextContent('v1.2.0')
    expect(within(still).getByText('ghcr.io/runnel-stream/csv@sha256:aa12')).toBeInTheDocument()
  })

  it('after deleting the only version the dialog closes and the list is refetched', async () => {
    let gone = false
    const f = routes({
      'GET /api/rills': () => ({ body: gone ? [csv] : [csv, upper] }),
      'DELETE /api/rills/upper/1.0.0': () => {
        gone = true
        return { status: 204 }
      },
    })
    const { user, dialog } = await open('upper', 'Uppercase')
    await within(dialog).findByText('ghcr.io/runnel-stream/upper@sha256:bb')
    const before = f.callsTo('GET /api/rills').length
    await user.click(within(dialog).getByRole('button', { name: 'Delete this version' }))
    const confirm = await screen.findByRole('dialog', { name: 'Delete upper@1.0.0?' })
    await user.click(within(confirm).getByRole('button', { name: 'Delete' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    expect(f.callsTo('DELETE /api/rills/upper/1.0.0')).toHaveLength(1)
    expect(await screen.findByText('upper@1.0.0 deleted.')).toBeInTheDocument()
    await waitFor(() => expect(f.callsTo('GET /api/rills').length).toBeGreaterThan(before))
    await waitFor(() => expect(within(screen.getByRole('main')).queryByText('upper', { selector: 'td *' })).not.toBeInTheDocument())
  })

  it('after deleting a version others remain: the newest remaining one is shown', async () => {
    let gone = false
    routes({
      'GET /api/rills': () => ({ body: gone ? [{ ...csv, versions: ['v1.0.0', 'v1.1.0'], ports: csv.ports.slice(0, 2) }, upper] : [csv, upper] }),
      'DELETE /api/rills/csv/v1.2.0': () => {
        gone = true
        return { status: 204 }
      },
    })
    const { user, dialog } = await open('csv', 'CSV reader')
    await within(dialog).findByText('ghcr.io/runnel-stream/csv@sha256:aa12')
    await user.click(within(dialog).getByRole('button', { name: 'Delete this version' }))
    await user.click(within(await screen.findByRole('dialog', { name: 'Delete csv@v1.2.0?' })).getByRole('button', { name: 'Delete' }))
    expect(await screen.findByText('csv@v1.2.0 deleted.')).toBeInTheDocument()
    const still = screen.getByRole('dialog', { name: 'CSV reader' })
    await waitFor(() => expect(within(still).getByRole('combobox', { name: 'Version' })).toHaveTextContent('v1.1.0'))
    expect(await within(still).findByText('ghcr.io/runnel-stream/csv@sha256:aa11')).toBeInTheDocument()
  })

  it('after a delete the deleted version is not read again', async () => {
    let gone = false
    const f = routes({
      'GET /api/rills': () => ({ body: gone ? [{ ...csv, versions: ['v1.0.0', 'v1.1.0'], ports: csv.ports.slice(0, 2) }, upper] : [csv, upper] }),
      'GET /api/rills/csv/v1.2.0': () => (gone ? { status: 404, body: { error: 'rill csv@v1.2.0 is not installed' } } : { body: csv12 }),
      'DELETE /api/rills/csv/v1.2.0': () => {
        gone = true
        return { status: 204 }
      },
    })
    const { user, dialog } = await open('csv', 'CSV reader')
    await within(dialog).findByText('ghcr.io/runnel-stream/csv@sha256:aa12')
    const before = f.callsTo('GET /api/rills/csv/v1.2.0').length
    await user.click(within(dialog).getByRole('button', { name: 'Delete this version' }))
    await user.click(within(await screen.findByRole('dialog', { name: 'Delete csv@v1.2.0?' })).getByRole('button', { name: 'Delete' }))
    expect(await within(dialog).findByText('ghcr.io/runnel-stream/csv@sha256:aa11')).toBeInTheDocument()
    // Let any refetch the delete started reach the server.
    await new Promise((r) => setTimeout(r, 50))
    expect(f.callsTo('GET /api/rills/csv/v1.2.0')).toHaveLength(before)
  })

  it('deleting the only version closes the dialog without showing that the version cannot be read', async () => {
    let gone = false
    const f = routes({
      'GET /api/rills': () => ({ body: gone ? [csv] : [csv, upper] }),
      'GET /api/rills/upper/1.0.0': () => (gone ? { status: 404, body: { error: 'rill upper@1.0.0 is not installed' } } : { body: upper1 }),
      'DELETE /api/rills/upper/1.0.0': () => {
        gone = true
        return { status: 204 }
      },
    })
    const { user, dialog } = await open('upper', 'Uppercase')
    await within(dialog).findByText('ghcr.io/runnel-stream/upper@sha256:bb')
    const before = f.callsTo('GET /api/rills/upper/1.0.0').length
    // Every node added from here on is looked at, even one removed again
    // before a check could see it.
    let seen = false
    const watch = new MutationObserver((records) => {
      for (const r of records) for (const n of r.addedNodes) if (n.textContent?.includes('This version cannot be read')) seen = true
    })
    watch.observe(document.body, { childList: true, subtree: true })
    await user.click(within(dialog).getByRole('button', { name: 'Delete this version' }))
    await user.click(within(await screen.findByRole('dialog', { name: 'Delete upper@1.0.0?' })).getByRole('button', { name: 'Delete' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    await new Promise((r) => setTimeout(r, 50))
    watch.disconnect()
    expect(seen).toBe(false)
    expect(f.callsTo('GET /api/rills/upper/1.0.0')).toHaveLength(before)
  })

  it('long unbroken values wrap inside the dialog; outputs of the same name are listed', async () => {
    const long = 'a'.repeat(200)
    const wide: RillSummary = { ...upper, name: `n${long}`, title: `T${long}`, registry: `r${long}` }
    const wideDetail: RillDetail = {
      ...upper1,
      name: wide.name,
      descriptor: {
        ...upper1.descriptor,
        outputs: [
          { name: `o${long}`, mediaType: `m/${long}` },
          { name: `o${long}`, mediaType: 'text/plain' },
        ],
        needs: [{ kind: 'static', name: `k${long}` }],
      },
    }
    routes({ 'GET /api/rills': { body: [wide] }, [`GET /api/rills/${wide.name}/1.0.0`]: { body: wideDetail } })
    const error = vi.spyOn(console, 'error')
    const { dialog } = await open(wide.name, wide.title)
    await within(dialog).findByText(`m/${long}`)
    expect({
      title: within(dialog).getByRole('heading', { name: wide.title }).className,
      name: within(dialog).getByText(wide.name, { selector: 'span' }).className,
      registry: within(dialog).getByText(`from ${wide.registry}`).className,
      output: within(dialog).getAllByText(`o${long}`)[0].className,
      media: within(dialog).getByText(`m/${long}`).className,
      outputRow: within(dialog).getByText(`m/${long}`).parentElement!.className,
      need: within(dialog).getByText(`k${long}`).className,
    }).toEqual({
      title: expect.stringContaining('break-words'),
      name: expect.stringContaining('break-all'),
      registry: expect.stringContaining('break-all'),
      output: expect.stringContaining('break-all'),
      media: expect.stringContaining('break-all'),
      outputRow: expect.stringContaining('min-w-0'),
      need: expect.stringContaining('break-all'),
    })
    expect(within(dialog).getAllByText(`o${long}`)).toHaveLength(2)
    expect(error.mock.calls.flat().join(' ')).not.toMatch(/same key/)
    error.mockRestore()
  })
})
