import { cleanup, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Registry } from '../../lib/types'
import { renderApp } from '../../test/render'
import { FakeEventSource, mockFetch, type Route } from '../../test/server'

// shown records the target and open flag each dialog is rendered with, so
// that a test can see what a dialog shows while it closes (jsdom has no
// close animation to look at).
const shown = vi.hoisted(() => ({
  scan: [] as { registry: string; open: boolean }[],
  credentials: [] as { registry: string; open: boolean }[],
  edit: [] as { registry: string | undefined; open: boolean }[],
}))
vi.mock('../../components/cluster/ScanDialog', async (original) => {
  const m = await original<typeof import('../../components/cluster/ScanDialog')>()
  return {
    ...m,
    ScanDialog: (p: Parameters<typeof m.ScanDialog>[0]) => {
      shown.scan.push({ registry: p.registry, open: p.open })
      return <m.ScanDialog {...p} />
    },
  }
})
vi.mock('../../components/cluster/RegistryCredentialsDialog', async (original) => {
  const m = await original<typeof import('../../components/cluster/RegistryCredentialsDialog')>()
  return {
    ...m,
    RegistryCredentialsDialog: (p: Parameters<typeof m.RegistryCredentialsDialog>[0]) => {
      shown.credentials.push({ registry: p.registry, open: p.open })
      return <m.RegistryCredentialsDialog {...p} />
    },
  }
})
vi.mock('../../components/cluster/RegistryDialog', async (original) => {
  const m = await original<typeof import('../../components/cluster/RegistryDialog')>()
  return {
    ...m,
    RegistryDialog: (p: Parameters<typeof m.RegistryDialog>[0]) => {
      shown.edit.push({ registry: p.registry?.name, open: p.open })
      return <m.RegistryDialog {...p} />
    },
  }
})

const pub: Registry = { name: 'pub', url: 'ghcr.io/runnel-stream', repositories: [], hidden: [], private: false, insecure: false }
const lab: Registry = {
  name: 'lab',
  url: '10.0.0.5:5000/team',
  repositories: ['team/csv', 'team/json'],
  hidden: ['team/old'],
  private: true,
  insecure: true,
}

function routes(over: Record<string, Route> = {}) {
  return mockFetch({
    'GET /api/ping': { body: { version: 'v1' } },
    'GET /api/projects': { body: [] },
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
  return (await within(main).findByRole('cell', { name })).closest('tr')!
}

describe('registries tab', () => {
  it('lists registries with private and insecure badges, and "all" for no repositories', async () => {
    routes()
    renderApp('/cluster/registries')
    const main = screen.getByRole('main')
    expect(await within(main).findByText('Registries are where rills are found. A scan reads image labels; it never pulls or runs an image.')).toBeInTheDocument()

    const l = within(await row('lab')).getAllByRole('cell')
    expect(l[1]).toHaveTextContent('10.0.0.5:5000/team')
    expect(l[1]).toHaveClass('font-mono')
    expect(within(l[2]).getByText('2')).toHaveAttribute('title', 'team/csv, team/json')
    expect(within(l[3]).getByText('private')).toBeInTheDocument()
    expect(within(l[3]).getByText('insecure')).toBeInTheDocument()

    const p = within(await row('pub')).getAllByRole('cell')
    expect(p[1]).toHaveTextContent('ghcr.io/runnel-stream')
    expect(p[2]).toHaveTextContent('all')
    expect(within(p[3]).queryByText('private')).not.toBeInTheDocument()
    expect(within(p[3]).queryByText('insecure')).not.toBeInTheDocument()

    for (const name of ['Scan lab', 'Edit lab', 'Set credentials of lab', 'Remove lab', 'Scan pub', 'Edit pub', 'Set credentials of pub', 'Remove pub']) {
      expect(within(main).getByRole('button', { name })).toBeInTheDocument()
    }
    expect(within(main).getByRole('button', { name: 'Scan pub' })).toHaveTextContent('Scan')
  })

  it('shows the empty state with Add registry', async () => {
    routes({ 'GET /api/registries': { body: [] } })
    renderApp('/cluster/registries')
    const main = screen.getByRole('main')
    expect(await within(main).findByText('No registries')).toBeInTheDocument()
    expect(within(main).getByText('Add a registry to find and install rills.')).toBeInTheDocument()
    expect(within(main).getByRole('button', { name: 'Add registry' })).toBeInTheDocument()
  })

  it('adds a registry: PUT {url, repositories, hidden, insecure} with lines split and trimmed', async () => {
    const user = userEvent.setup()
    const added: Registry = { name: 'mine', url: 'ghcr.io/me', repositories: ['me/a', 'me/b'], hidden: ['me/old'], private: false, insecure: true }
    const f = routes({ 'PUT /api/registries/mine': { status: 201, body: added } })
    renderApp('/cluster/registries')
    await user.click(await screen.findByRole('button', { name: 'Add registry' }))
    const dialog = await screen.findByRole('dialog', { name: 'Add registry' })
    await user.type(within(dialog).getByLabelText('Name'), 'mine')
    await user.type(within(dialog).getByLabelText('URL'), 'ghcr.io/me')
    await user.type(within(dialog).getByLabelText('Repositories'), '  me/a \n\n me/b\n')
    await user.type(within(dialog).getByLabelText('Hidden'), ' me/old \n  \n')
    await user.click(within(dialog).getByRole('switch', { name: 'Insecure' }))
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(f.callsTo('PUT /api/registries/mine')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('PUT /api/registries/mine')[0].body!)).toEqual({
      url: 'ghcr.io/me',
      repositories: ['me/a', 'me/b'],
      hidden: ['me/old'],
      insecure: true,
    })
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    expect(await screen.findByText('Registry mine added.')).toBeInTheDocument()
    // The list is read again.
    await waitFor(() => expect(f.callsTo('GET /api/registries').length).toBeGreaterThan(1))
  })

  it('refuses a url with a scheme without a request', async () => {
    const user = userEvent.setup()
    const f = routes()
    renderApp('/cluster/registries')
    await user.click(await screen.findByRole('button', { name: 'Add registry' }))
    const dialog = await screen.findByRole('dialog', { name: 'Add registry' })
    await user.type(within(dialog).getByLabelText('Name'), 'mine')
    await user.type(within(dialog).getByLabelText('URL'), 'https://ghcr.io/me')
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent('Give the host and path without a scheme, such as ghcr.io/runnel-stream')
    expect(f.calls.filter((c) => c.method === 'PUT')).toHaveLength(0)
    expect(screen.getByRole('dialog')).toBeInTheDocument()
  })

  it('edit of an insecure registry sends insecure true and the stored hidden list', async () => {
    const user = userEvent.setup()
    const f = routes({ 'PUT /api/registries/lab': { body: { ...lab, repositories: [...lab.repositories, 'team/xml'] } } })
    renderApp('/cluster/registries')
    await user.click(await screen.findByRole('button', { name: 'Edit lab' }))
    const dialog = await screen.findByRole('dialog', { name: 'Edit registry lab' })
    expect(within(dialog).queryByLabelText('Name')).not.toBeInTheDocument()
    expect(within(dialog).getByLabelText('URL')).toBeDisabled()
    expect(within(dialog).getByLabelText('URL')).toHaveValue('10.0.0.5:5000/team')
    expect(within(dialog).getByText('The url cannot be changed; add another registry instead.')).toBeInTheDocument()
    const insecure = within(dialog).getByRole('switch', { name: 'Insecure' })
    expect(insecure).toBeDisabled()
    expect(insecure).toBeChecked()
    expect(within(dialog).getByLabelText('Hidden')).toHaveValue('team/old')
    const repos = within(dialog).getByLabelText('Repositories')
    expect(repos).toHaveValue('team/csv\nteam/json')
    await user.type(repos, '\nteam/xml')
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(f.callsTo('PUT /api/registries/lab')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('PUT /api/registries/lab')[0].body!)).toEqual({
      url: '10.0.0.5:5000/team',
      repositories: ['team/csv', 'team/json', 'team/xml'],
      hidden: ['team/old'],
      insecure: true,
    })
    expect(await screen.findByText('Registry lab saved.')).toBeInTheDocument()
  })

  it('writes credentials as {dockerconfigjson: <text>} and refuses text without auths', async () => {
    const user = userEvent.setup()
    const config = '{"auths":{"10.0.0.5:5000":{"auth":"dXNlcjpodW50ZXIy"}}}'
    const f = routes({ 'PUT /api/registries/lab/credentials': { status: 204 } })
    renderApp('/cluster/registries')
    await user.click(await screen.findByRole('button', { name: 'Set credentials of lab' }))
    const dialog = await screen.findByRole('dialog', { name: 'Credentials of lab' })
    expect(within(dialog).getByText('Write-only: stored credentials are never shown. Writing replaces them.')).toBeInTheDocument()
    const box = within(dialog).getByLabelText('Docker config (the text of ~/.docker/config.json)')
    expect(box.tagName).toBe('TEXTAREA')
    expect(box).toHaveValue('')
    for (const bad of ['{"credsStore":"desktop"}', '{"auths":[]}', 'not json', '[]']) {
      await user.clear(box)
      await user.click(box)
      await user.paste(bad)
      await user.click(within(dialog).getByRole('button', { name: 'Write' }))
      expect(await within(dialog).findByRole('alert')).toHaveTextContent('This is not a Docker config with an auths object.')
    }
    expect(f.callsTo('PUT /api/registries/lab/credentials')).toHaveLength(0)
    await user.clear(box)
    await user.click(box)
    await user.paste(config)
    await user.click(within(dialog).getByRole('button', { name: 'Write' }))
    await waitFor(() => expect(f.callsTo('PUT /api/registries/lab/credentials')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('PUT /api/registries/lab/credentials')[0].body!)).toEqual({ dockerconfigjson: config })
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    expect(await screen.findByText('Credentials of lab written.')).toBeInTheDocument()
    expect(document.body.textContent).not.toContain('dXNlcjpodW50ZXIy')
  })

  it('drops the typed docker config when the dialog closes', async () => {
    const user = userEvent.setup()
    const refusal = 'dockerconfigjson must be a JSON object with an "auths" object, as in ~/.docker/config.json'
    routes({ 'PUT /api/registries/lab/credentials': { status: 400, body: { error: refusal } } })
    const { client } = renderApp('/cluster/registries')
    await user.click(await screen.findByRole('button', { name: 'Set credentials of lab' }))
    let dialog = await screen.findByRole('dialog', { name: 'Credentials of lab' })
    await user.click(within(dialog).getByLabelText('Docker config (the text of ~/.docker/config.json)'))
    await user.paste('{"auths":{"h":{"auth":"czNjcjN0"}}}')
    await user.click(within(dialog).getByRole('button', { name: 'Write' }))
    const alert = await within(dialog).findByRole('alert')
    expect(alert).toHaveTextContent(refusal)
    expect(alert.textContent).not.toContain('czNjcjN0')
    await user.click(within(dialog).getByRole('button', { name: 'Cancel' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    await waitFor(() => expect(JSON.stringify(client.getMutationCache().getAll().map((m) => m.state))).not.toContain('czNjcjN0'))
    expect(JSON.stringify(client.getQueryCache().getAll().map((q) => q.state.data))).not.toContain('czNjcjN0')
    expect(document.body.textContent).not.toContain('czNjcjN0')
    // Opened again, it starts empty, with no error.
    await user.click(screen.getByRole('button', { name: 'Set credentials of lab' }))
    dialog = await screen.findByRole('dialog', { name: 'Credentials of lab' })
    expect(within(dialog).getByLabelText('Docker config (the text of ~/.docker/config.json)')).toHaveValue('')
    expect(within(dialog).queryByRole('alert')).not.toBeInTheDocument()
  })

  it('dialogs keep their registry while they close, so their titles do not blank out', async () => {
    const user = userEvent.setup()
    routes({ 'POST /api/registries/pub/scan': { stream: ['event: result\ndata: {"registry":"pub","candidates":[]}\n\n'] } })
    renderApp('/cluster/registries')
    const main = screen.getByRole('main')
    await row('pub')
    shown.scan.length = 0
    shown.credentials.length = 0
    shown.edit.length = 0

    await user.click(within(main).getByRole('button', { name: 'Scan pub' }))
    let dialog = await screen.findByRole('dialog', { name: 'Scan: pub' })
    await user.click(within(dialog).getByRole('button', { name: 'Close' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())

    await user.click(within(main).getByRole('button', { name: 'Set credentials of pub' }))
    dialog = await screen.findByRole('dialog', { name: 'Credentials of pub' })
    await user.click(within(dialog).getByRole('button', { name: 'Cancel' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())

    await user.click(within(main).getByRole('button', { name: 'Edit pub' }))
    dialog = await screen.findByRole('dialog', { name: 'Edit registry pub' })
    await user.click(within(dialog).getByRole('button', { name: 'Cancel' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())

    // Once opened on pub, every render, the closing ones included, names pub.
    for (const [list, name] of [
      [shown.scan, 'scan'],
      [shown.credentials, 'credentials'],
      [shown.edit, 'edit'],
    ] as const) {
      const from = list.findIndex((p) => p.open)
      expect(from, name).toBeGreaterThanOrEqual(0)
      const after = list.slice(from)
      expect(after.some((p) => !p.open), name).toBe(true)
      expect(after.map((p) => p.registry), name).toEqual(after.map(() => 'pub'))
    }
  })

  it('a refused remove shows the rills installed from it', async () => {
    const user = userEvent.setup()
    const refusal = 'registry lab has rills installed from it (csv, json): remove their versions first'
    const f = routes({ 'DELETE /api/registries/lab': { status: 409, body: { error: refusal } } })
    renderApp('/cluster/registries')
    await user.click(await screen.findByRole('button', { name: 'Remove lab' }))
    const dialog = await screen.findByRole('dialog', { name: 'Remove registry lab?' })
    await user.click(within(dialog).getByRole('button', { name: 'Remove' }))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent('(csv, json)')
    expect(f.callsTo('DELETE /api/registries/lab')).toHaveLength(1)
    expect(screen.getByRole('dialog', { name: 'Remove registry lab?' })).toBeInTheDocument()
    expect(within(screen.getByRole('main', { hidden: true })).getByRole('cell', { name: 'lab', hidden: true })).toBeInTheDocument()
  })

  it('a remove answered 200 with a warning toasts the warning', async () => {
    const user = userEvent.setup()
    const warning = 'Secret runnel-registries/lab-pull was not made by Runnel for registry lab and was left in place'
    const f = routes({ 'DELETE /api/registries/lab': { status: 200, body: { warning } } })
    renderApp('/cluster/registries')
    await user.click(await screen.findByRole('button', { name: 'Remove lab' }))
    const dialog = await screen.findByRole('dialog', { name: 'Remove registry lab?' })
    await user.click(within(dialog).getByRole('button', { name: 'Remove' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    expect(f.callsTo('DELETE /api/registries/lab')).toHaveLength(1)
    expect(await screen.findByText(warning)).toBeInTheDocument()
  })
})
