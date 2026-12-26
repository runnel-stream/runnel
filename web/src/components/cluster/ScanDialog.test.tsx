import { cleanup, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { InstallAnswer, Registry, ScanCandidate, ScanProgress } from '../../lib/types'
import { renderApp } from '../../test/render'
import { FakeEventSource, mockFetch, type MockAnswer, type Route } from '../../test/server'

const pub: Registry = { name: 'pub', url: 'ghcr.io/runnel-stream', repositories: [], hidden: [], private: false, insecure: false }

const csv: ScanCandidate = {
  repository: 'runnel-stream/csv',
  tag: 'v1.2.0',
  version: 'v1.2.0',
  image: 'ghcr.io/runnel-stream/csv@sha256:aa',
  name: 'csv',
  title: 'CSV reader',
  category: 'files',
  network: false,
  size: 2048,
  installed: false,
}
const json: ScanCandidate = {
  repository: 'runnel-stream/json',
  tag: '0.3.1',
  version: '0.3.1',
  image: 'ghcr.io/runnel-stream/json@sha256:bb',
  name: 'json',
  title: 'json',
  category: 'files',
  network: false,
  size: 5 * 1024 * 1024,
  installed: true,
}
const xml: ScanCandidate = { ...csv, repository: 'runnel-stream/xml', tag: 'v2.0.0', version: 'v2.0.0', image: 'ghcr.io/runnel-stream/xml@sha256:cc', name: 'xml', title: 'XML reader' }
const notRill: ScanCandidate = {
  repository: 'runnel-stream/base',
  tag: 'v1.0.0',
  version: 'v1.0.0',
  image: 'ghcr.io/runnel-stream/base@sha256:dd',
  network: false,
  size: 1000,
  problem: 'no runnel.stream/descriptor label',
  installed: false,
}

const frame = (event: string, data: unknown) => `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`
const progress = (p: ScanProgress) => frame('progress', p)
const result = (candidates: ScanCandidate[]) => frame('result', { registry: 'pub', candidates })

function routes(over: Record<string, Route> = {}) {
  return mockFetch({
    'GET /api/ping': { body: { version: 'v1' } },
    'GET /api/projects': { body: [] },
    'GET /api/registries': { body: [pub] },
    ...over,
  })
}

// held is a route whose answer waits until release is called.
function held() {
  let release!: (a: MockAnswer) => void
  const answer = new Promise<MockAnswer>((r) => (release = r))
  return { route: () => answer, release }
}

const installed = (c: ScanCandidate): InstallAnswer => ({ name: c.name!, version: c.version, registry: 'pub', image: c.image, rill: `${c.name}@${c.version}` })

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

async function openScan() {
  const user = userEvent.setup()
  renderApp('/cluster/registries')
  await user.click(await screen.findByRole('button', { name: 'Scan pub' }))
  return { user, dialog: await screen.findByRole('dialog', { name: 'Scan: pub' }) }
}

function candidateRow(dialog: HTMLElement, name: string) {
  return within(dialog).getByRole('cell', { name: new RegExp(`^${name}`) }).closest('tr')!
}

describe('scan dialog', () => {
  it('scan shows progress lines, then candidates with Install, Installed and problem rows', async () => {
    const scan = held()
    const f = routes({ 'POST /api/registries/pub/scan': scan.route })
    const { dialog } = await openScan()
    expect(within(dialog).getByRole('switch', { name: 'All versions' })).not.toBeChecked()
    expect(await within(dialog).findByText('Scanning…')).toBeInTheDocument()
    scan.release({
      stream: [
        progress({ repository: 'runnel-stream/csv', tags: 3, ms: 41, error: '' }),
        progress({ repository: 'runnel-stream/broken', tags: 0, ms: 12, error: 'unauthorized: authentication required' }),
        result([csv, json, notRill]),
      ],
    })
    expect(await within(dialog).findByText('runnel-stream/csv — 3 tags, 41 ms')).toBeInTheDocument()
    const bad = within(dialog).getByText('runnel-stream/broken — unauthorized: authentication required')
    expect(bad).toHaveClass('text-destructive')
    expect(within(dialog).queryByText('Scanning…')).not.toBeInTheDocument()
    expect(f.callsTo('POST /api/registries/pub/scan')).toHaveLength(1)
    expect(f.callsTo('POST /api/registries/pub/scan')[0].url.search).toBe('')

    const headers = within(dialog).getAllByRole('columnheader').map((h) => h.textContent)
    expect(headers.slice(0, 4)).toEqual(['Name', 'Category', 'Version', 'Size'])

    const c = within(candidateRow(dialog, 'csv')).getAllByRole('cell')
    // The title is under the name when it differs.
    expect(c[0]).toHaveTextContent('csvCSV reader')
    expect(c[1]).toHaveTextContent('files')
    expect(c[2]).toHaveTextContent('v1.2.0')
    expect(c[3]).toHaveTextContent('2.0 KB')
    expect(within(c[4]).getByRole('button', { name: 'Install' })).toBeEnabled()

    const j = within(candidateRow(dialog, 'json')).getAllByRole('cell')
    // A title equal to the name is not repeated.
    expect(j[0]).toHaveTextContent(/^json$/)
    expect(j[3]).toHaveTextContent('5.0 MB')
    expect(j[4]).toHaveTextContent('Installed')
    expect(within(j[4]).queryByRole('button')).not.toBeInTheDocument()

    const b = within(candidateRow(dialog, 'runnel-stream/base')).getAllByRole('cell')
    expect(b[4]).toHaveTextContent('no runnel.stream/descriptor label')
    expect(within(b[4]).getByText('no runnel.stream/descriptor label')).toHaveClass('text-muted-foreground')
    expect(within(b[4]).queryByRole('button')).not.toBeInTheDocument()
  })

  it('install posts registry, repository and tag of the row and turns it to Installed', async () => {
    const install = held()
    const f = routes({
      'POST /api/registries/pub/scan': { stream: [result([csv, json])] },
      'POST /api/rills/install': install.route,
    })
    const { user, dialog } = await openScan()
    const button = await within(dialog).findByRole('button', { name: 'Install' })
    await user.click(button)
    await waitFor(() => expect(f.callsTo('POST /api/rills/install')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('POST /api/rills/install')[0].body!)).toEqual({ registry: 'pub', repository: 'runnel-stream/csv', tag: 'v1.2.0' })
    // Busy while the install is in flight.
    expect(within(candidateRow(dialog, 'csv')).getByRole('button', { name: 'Install' })).toBeDisabled()
    install.release({ body: installed(csv) })
    await waitFor(() => expect(within(candidateRow(dialog, 'csv')).queryByRole('button')).not.toBeInTheDocument())
    expect(within(candidateRow(dialog, 'csv')).getAllByRole('cell')[4]).toHaveTextContent('Installed')
    expect(await screen.findByText('Installed csv@v1.2.0')).toBeInTheDocument()
  })

  it('an install failure shows under its row and leaves other rows usable', async () => {
    const refusal = 'rill csv is installed from registry other, not pub: remove it first'
    const f = routes({
      'POST /api/registries/pub/scan': { stream: [result([csv, xml])] },
      'POST /api/rills/install': (req) =>
        JSON.parse(req.body!).repository === 'runnel-stream/csv' ? { status: 400, body: { error: refusal } } : { body: installed(xml) },
    })
    const { user, dialog } = await openScan()
    await within(dialog).findByRole('cell', { name: /^csv/ })
    await user.click(within(candidateRow(dialog, 'csv')).getByRole('button', { name: 'Install' }))
    const alert = await within(dialog).findByRole('alert')
    expect(alert).toHaveTextContent(refusal)
    // The error is in the line under the csv row.
    expect(candidateRow(dialog, 'csv').nextElementSibling).toContainElement(alert)
    expect(within(candidateRow(dialog, 'csv')).getByRole('button', { name: 'Install' })).toBeEnabled()

    await user.click(within(candidateRow(dialog, 'xml')).getByRole('button', { name: 'Install' }))
    await waitFor(() => expect(within(candidateRow(dialog, 'xml')).getAllByRole('cell')[4]).toHaveTextContent('Installed'))
    expect(f.callsTo('POST /api/rills/install')).toHaveLength(2)
    // The csv row keeps its own state: its error and its button.
    expect(within(dialog).getByRole('alert')).toHaveTextContent(refusal)
    expect(within(candidateRow(dialog, 'csv')).getByRole('button', { name: 'Install' })).toBeEnabled()
  })

  it('a stopped scan says so and Scan again starts a new one', async () => {
    let n = 0
    const f = routes({
      'POST /api/registries/pub/scan': () =>
        ++n === 1 ? { stream: [progress({ repository: 'runnel-stream/csv', tags: 3, ms: 41, error: '' })] } : { stream: [result([csv])] },
    })
    const { user, dialog } = await openScan()
    expect(await within(dialog).findByText('The scan stopped before it finished.')).toBeInTheDocument()
    expect(within(dialog).queryByText('Scanning…')).not.toBeInTheDocument()
    await user.click(within(dialog).getByRole('button', { name: 'Scan again' }))
    expect(await within(dialog).findByRole('cell', { name: /^csv/ })).toBeInTheDocument()
    expect(f.callsTo('POST /api/registries/pub/scan')).toHaveLength(2)
    expect(within(dialog).queryByText('The scan stopped before it finished.')).not.toBeInTheDocument()
    // The second scan starts from nothing: no progress line of the first.
    expect(within(dialog).queryByText('runnel-stream/csv — 3 tags, 41 ms')).not.toBeInTheDocument()
  })

  it('a failed scan shows its error and Scan again; All versions scans with allTags', async () => {
    const text = 'registry pub (ghcr.io/runnel-stream) did not list its repositories (unauthorized): name them in the registry\'s repositories'
    const f = routes({
      // First: a key without a query matches any query.
      'POST /api/registries/pub/scan?allTags=1': { stream: [result([])] },
      'POST /api/registries/pub/scan': { stream: [frame('error', { error: text })] },
    })
    const { user, dialog } = await openScan()
    expect(await within(dialog).findByText(text)).toBeInTheDocument()
    expect(within(dialog).getByRole('button', { name: 'Scan again' })).toBeInTheDocument()
    await user.click(within(dialog).getByRole('switch', { name: 'All versions' }))
    expect(await within(dialog).findByText('No images found in this registry.')).toBeInTheDocument()
    expect(f.callsTo('POST /api/registries/pub/scan?allTags=1')).toHaveLength(1)
  })

  it('a long problem wraps instead of pushing the last column out of view', async () => {
    const long = 'x'.repeat(300)
    routes({ 'POST /api/registries/pub/scan': { stream: [result([{ ...notRill, problem: long }])] } })
    const { dialog } = await openScan()
    const text = await within(dialog).findByText(long)
    const cell = text.closest('td')!
    // Neither the text nor its cell keeps the text on one line.
    for (let el: HTMLElement | null = text; el && el !== cell.parentElement; el = el.parentElement) {
      expect(el).not.toHaveClass('whitespace-nowrap')
    }
    expect(text).toHaveClass('whitespace-normal', 'break-words')
  })

  it('renders a candidate title that looks like HTML as text', async () => {
    const title = '<img src=x onerror="alert(1)"><b>bold</b>'
    routes({ 'POST /api/registries/pub/scan': { stream: [result([{ ...csv, title, description: '<script>alert(2)</script>' }])] } })
    const { dialog } = await openScan()
    expect(await within(dialog).findByText(title)).toBeInTheDocument()
    expect(dialog.querySelector('img')).toBeNull()
    expect(dialog.querySelector('b')).toBeNull()
    expect(dialog.querySelector('script')).toBeNull()
  })
})
