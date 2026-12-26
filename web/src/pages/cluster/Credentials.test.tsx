import { cleanup, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { formatTime } from '../../lib/format'
import type { Credential, ProjectSummary } from '../../lib/types'
import { renderApp } from '../../test/render'
import { FakeEventSource, mockFetch, type Route } from '../../test/server'

const warning = "plain keys: sessions cannot be narrowed to the node's permissions"
const failure = 'credential "g": material was not written for this credential'
// An hour and two hours ago, so that both read "…h ago".
const mintTime = new Date(Date.now() - 3_600_000).toISOString()
const failureTime = new Date(Date.now() - 7_200_000).toISOString()

const awsCred: Credential = {
  name: 'c',
  kind: 'aws',
  source: { type: 'aws-keys', region: 'eu-west-2' },
  projects: ['a', 'b', 'c', 'd'],
  defaultFor: ['a'],
  description: 'Main AWS',
  status: { lastMint: mintTime },
  warning,
}

const gcpCred: Credential = {
  name: 'g',
  kind: 'gcp',
  source: { type: 'gcp-impersonate', serviceAccount: 'runner@p.iam.gserviceaccount.com' },
  projects: ['a'],
  defaultFor: [],
  description: '',
  status: { lastFailure: failure, lastFailureTime: failureTime },
}

// "d" is granted to c but is no longer a project.
const projects: ProjectSummary[] = [
  { name: 'a', environments: [] },
  { name: 'b', environments: [] },
  { name: 'c', environments: [] },
]

function routes(over: Record<string, Route> = {}) {
  return mockFetch({
    'GET /api/ping': { body: { version: 'v1' } },
    'GET /api/projects': { body: projects },
    'GET /api/credentials': { body: [awsCred, gcpCred] },
    ...over,
  })
}

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

async function pick(dialog: HTMLElement, label: string, option: string) {
  const user = userEvent.setup()
  await user.click(within(dialog).getByRole('combobox', { name: label }))
  await user.click(await screen.findByRole('option', { name: option }))
}

function group(dialog: HTMLElement, name: string) {
  return within(within(dialog).getByRole('group', { name }))
}

describe('credentials tab', () => {
  it('lists credentials with source, projects, default-for, last mint, last failure and the warning', async () => {
    routes()
    renderApp('/cluster/credentials')
    const main = screen.getByRole('main')
    const c = (await within(main).findByRole('cell', { name: 'c' })).closest('tr')!
    const cells = within(c).getAllByRole('cell')
    expect(cells[1]).toHaveTextContent('aws')
    expect(cells[2]).toHaveTextContent('aws-keys')
    expect(within(cells[2]).getByLabelText(warning)).toBeInTheDocument()
    expect(cells[3]).toHaveTextContent('a, b, c+1')
    expect(cells[4]).toHaveTextContent('a')
    expect(within(cells[5]).getByText(/ago$/)).toHaveAttribute('title', formatTime(mintTime))
    expect(cells[6]).toHaveTextContent('—')

    const g = within(main).getByRole('cell', { name: 'g' }).closest('tr')!
    const gcells = within(g).getAllByRole('cell')
    expect(gcells[2]).toHaveTextContent('gcp-impersonate')
    expect(within(gcells[2]).getByText('runner@p.iam.gserviceaccount.com')).toHaveAttribute('title', 'runner@p.iam.gserviceaccount.com')
    expect(within(gcells[2]).queryByLabelText(warning)).not.toBeInTheDocument()
    expect(gcells[4]).toHaveTextContent('—')
    expect(gcells[5]).toHaveTextContent('—')
    expect(within(gcells[6]).getByText(failure)).toHaveAttribute('title', failure)
    expect(within(gcells[6]).getByText(/ago$/)).toHaveAttribute('title', formatTime(failureTime))
    for (const name of ['Edit c', 'Set material of c', 'Delete c', 'Edit g', 'Set material of g', 'Delete g']) {
      expect(within(main).getByRole('button', { name })).toBeInTheDocument()
    }
  })

  it('shows the empty state with New credential', async () => {
    routes({ 'GET /api/credentials': { body: [] } })
    renderApp('/cluster/credentials')
    const main = screen.getByRole('main')
    expect(await within(main).findByText('No credentials')).toBeInTheDocument()
    expect(within(main).getByText('Add a credential to let pipeline nodes reach a cloud account or receive static values.')).toBeInTheDocument()
    expect(within(main).getByRole('button', { name: 'New credential' })).toBeInTheDocument()
  })

  it('creates: PUT with the whole spec, then opens the material dialog', async () => {
    const user = userEvent.setup()
    const created: Credential = {
      name: 'x',
      kind: 'aws',
      source: { type: 'aws-assume-role', roleARN: 'arn:aws:iam::1:role/x', region: 'eu-west-2' },
      projects: ['a'],
      defaultFor: ['a'],
      description: '',
      status: {},
    }
    const f = routes({ 'PUT /api/credentials/x': { status: 201, body: created } })
    renderApp('/cluster/credentials')
    await user.click(await screen.findByRole('button', { name: 'New credential' }))
    const dialog = await screen.findByRole('dialog')
    await user.type(within(dialog).getByLabelText('Name'), 'x')
    await pick(dialog, 'Kind', 'aws')
    await pick(dialog, 'Source', 'aws-assume-role')
    await user.type(within(dialog).getByLabelText('Role ARN'), 'arn:aws:iam::1:role/x')
    await user.type(within(dialog).getByLabelText('Region'), 'eu-west-2')
    await user.click(group(dialog, 'Projects').getByLabelText('a'))
    await user.click(group(dialog, 'Default for').getByLabelText('a'))
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(f.callsTo('PUT /api/credentials/x')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('PUT /api/credentials/x')[0].body!)).toEqual({
      kind: 'aws',
      source: { type: 'aws-assume-role', roleARN: 'arn:aws:iam::1:role/x', region: 'eu-west-2' },
      projects: ['a'],
      defaultFor: ['a'],
      description: '',
    })
    expect(await screen.findByRole('dialog', { name: 'Material of x' })).toBeInTheDocument()
    expect(screen.getAllByRole('dialog')).toHaveLength(1)
  })

  it('offers only the sources of the chosen kind and only the fields of the chosen source', async () => {
    const user = userEvent.setup()
    routes()
    renderApp('/cluster/credentials')
    await user.click(await screen.findByRole('button', { name: 'New credential' }))
    const dialog = await screen.findByRole('dialog')
    const fields = () => ['Service account', 'Role ARN', 'External ID', 'Region'].filter((l) => within(dialog).queryByLabelText(l))

    await pick(dialog, 'Kind', 'aws')
    await user.click(within(dialog).getByRole('combobox', { name: 'Source' }))
    expect(screen.getAllByRole('option').map((o) => o.textContent)).toEqual(['aws-keys', 'aws-assume-role'])
    await user.click(screen.getByRole('option', { name: 'aws-keys' }))
    expect(fields()).toEqual(['Region'])
    await pick(dialog, 'Source', 'aws-assume-role')
    expect(fields()).toEqual(['Role ARN', 'External ID', 'Region'])

    await pick(dialog, 'Kind', 'gcp')
    await user.click(within(dialog).getByRole('combobox', { name: 'Source' }))
    expect(screen.getAllByRole('option').map((o) => o.textContent)).toEqual(['gcp-key', 'gcp-impersonate'])
    await user.click(screen.getByRole('option', { name: 'gcp-key' }))
    expect(fields()).toEqual([])
    await pick(dialog, 'Source', 'gcp-impersonate')
    expect(fields()).toEqual(['Service account'])

    await pick(dialog, 'Kind', 'static')
    await user.click(within(dialog).getByRole('combobox', { name: 'Source' }))
    expect(screen.getAllByRole('option').map((o) => o.textContent)).toEqual(['static'])
    await user.click(screen.getByRole('option', { name: 'static' }))
    expect(fields()).toEqual([])
  })

  it('refuses a default-for project that is not granted, without a request', async () => {
    const user = userEvent.setup()
    const f = routes()
    renderApp('/cluster/credentials')
    await user.click(await screen.findByRole('button', { name: 'New credential' }))
    const dialog = await screen.findByRole('dialog')
    await user.type(within(dialog).getByLabelText('Name'), 'x')
    await user.click(group(dialog, 'Projects').getByLabelText('a'))
    await user.click(group(dialog, 'Default for').getByLabelText('a'))
    // Taking the grant away keeps the default, which is now refused.
    await user.click(group(dialog, 'Projects').getByLabelText('a'))
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent('Default for may name only granted projects: a is not granted.')
    expect(f.calls.filter((c) => c.method === 'PUT')).toHaveLength(0)
    expect(screen.getByRole('dialog')).toBeInTheDocument()
  })

  it('edit sends every stored field when only the description changes', async () => {
    const user = userEvent.setup()
    const f = routes({ 'PUT /api/credentials/c': { body: { ...awsCred, description: 'Main AWS account' } } })
    renderApp('/cluster/credentials')
    await user.click(await screen.findByRole('button', { name: 'Edit c' }))
    const dialog = await screen.findByRole('dialog')
    // "d" is no longer a project, but stays granted.
    expect(group(dialog, 'Projects').getByLabelText('d')).toBeChecked()
    const description = within(dialog).getByLabelText('Description')
    await user.clear(description)
    await user.type(description, 'Main AWS account')
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(f.callsTo('PUT /api/credentials/c')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('PUT /api/credentials/c')[0].body!)).toEqual({
      kind: 'aws',
      source: { type: 'aws-keys', region: 'eu-west-2' },
      projects: ['a', 'b', 'c', 'd'],
      defaultFor: ['a'],
      description: 'Main AWS account',
    })
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    expect(await screen.findByText('Credential c saved.')).toBeInTheDocument()
  })

  it('marks a granted project as gone only once the projects are read', async () => {
    const user = userEvent.setup()
    for (const answer of [() => new Promise<never>(() => {}), { status: 500, body: { error: 'boom' } }] as Route[]) {
      routes({ 'GET /api/projects': answer })
      renderApp('/cluster/credentials')
      await user.click(await screen.findByRole('button', { name: 'Edit c' }))
      const dialog = await screen.findByRole('dialog')
      // Pending or failed, every grant is listed, none marked gone.
      expect(group(dialog, 'Projects').getByLabelText('d')).toBeChecked()
      expect(within(dialog).queryByText(/no longer a project/)).not.toBeInTheDocument()
      cleanup()
    }

    routes()
    renderApp('/cluster/credentials')
    await user.click(await screen.findByRole('button', { name: 'Edit c' }))
    const dialog = await screen.findByRole('dialog')
    expect(await within(dialog).findByText(/no longer a project/)).toBeInTheDocument()
  })

  it('keeps the kind disabled on edit', async () => {
    const user = userEvent.setup()
    routes()
    renderApp('/cluster/credentials')
    await user.click(await screen.findByRole('button', { name: 'Edit c' }))
    const dialog = await screen.findByRole('dialog')
    expect(within(dialog).getByRole('combobox', { name: 'Kind' })).toBeDisabled()
    expect(within(dialog).getByRole('combobox', { name: 'Kind' })).toHaveTextContent('aws')
    expect(within(dialog).getByText('The kind cannot be changed; add another credential instead.')).toBeInTheDocument()
    expect(within(dialog).queryByLabelText('Name')).not.toBeInTheDocument()
  })

  it('writes aws material as {values:{accessKeyId,secretAccessKey}} and answers a toast without the values', async () => {
    const user = userEvent.setup()
    const f = routes({ 'PUT /api/credentials/c/material': { status: 204 } })
    const { client } = renderApp('/cluster/credentials')
    await user.click(await screen.findByRole('button', { name: 'Set material of c' }))
    const dialog = await screen.findByRole('dialog', { name: 'Material of c' })
    const id = within(dialog).getByLabelText('Access key ID')
    const secret = within(dialog).getByLabelText('Secret access key')
    for (const el of [id, secret]) {
      expect(el).toHaveAttribute('type', 'password')
      expect(el).toHaveAttribute('autocomplete', 'new-password')
      expect(el).toHaveAttribute('spellcheck', 'false')
      expect(el).toHaveValue('')
    }
    expect(within(dialog).getByText('Writing material replaces all of it. It is never shown again.')).toBeInTheDocument()
    await user.type(id, 'AKIA1')
    await user.type(secret, 's3cr3t')
    await user.click(within(dialog).getByRole('button', { name: 'Write' }))
    await waitFor(() => expect(f.callsTo('PUT /api/credentials/c/material')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('PUT /api/credentials/c/material')[0].body!)).toEqual({ values: { accessKeyId: 'AKIA1', secretAccessKey: 's3cr3t' } })
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    expect(await screen.findByText('Material of c written.')).toBeInTheDocument()
    expect(document.body.textContent).not.toContain('s3cr3t')
    expect(document.body.textContent).not.toContain('AKIA1')
    await waitFor(() => expect(JSON.stringify(client.getMutationCache().getAll().map((m) => m.state))).not.toContain('s3cr3t'))
  })

  it('gcp-impersonate with an empty key sends {values:{}}', async () => {
    const user = userEvent.setup()
    const f = routes({ 'PUT /api/credentials/g/material': { status: 204 } })
    renderApp('/cluster/credentials')
    await user.click(await screen.findByRole('button', { name: 'Set material of g' }))
    const dialog = await screen.findByRole('dialog', { name: 'Material of g' })
    const key = within(dialog).getByLabelText('Service-account key file (key.json)')
    expect(key.tagName).toBe('TEXTAREA')
    expect(key).toHaveAttribute('autocomplete', 'off')
    expect(within(dialog).getByText("Leave empty to use the broker's own identity.")).toBeInTheDocument()
    await user.click(within(dialog).getByRole('button', { name: 'Write' }))
    await waitFor(() => expect(f.callsTo('PUT /api/credentials/g/material')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('PUT /api/credentials/g/material')[0].body!)).toEqual({ values: {} })
  })

  it('drops typed material when the dialog closes after a failed save, and the error line does not hold it', async () => {
    const user = userEvent.setup()
    const refusal = 'credential c: source aws-keys needs the keys "accessKeyId", "secretAccessKey": "secretAccessKey" is missing or empty'
    routes({ 'PUT /api/credentials/c/material': { status: 400, body: { error: refusal } } })
    const { client } = renderApp('/cluster/credentials')
    await user.click(await screen.findByRole('button', { name: 'Set material of c' }))
    let dialog = await screen.findByRole('dialog', { name: 'Material of c' })
    await user.type(within(dialog).getByLabelText('Access key ID'), 'AKIA1')
    await user.type(within(dialog).getByLabelText('Secret access key'), 's3cr3t')
    await user.click(within(dialog).getByRole('button', { name: 'Write' }))
    const alert = await within(dialog).findByRole('alert')
    expect(alert).toHaveTextContent(refusal)
    expect(alert.textContent).not.toContain('AKIA1')
    expect(alert.textContent).not.toContain('s3cr3t')
    await user.click(within(dialog).getByRole('button', { name: 'Cancel' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    await waitFor(() => expect(JSON.stringify(client.getMutationCache().getAll().map((m) => m.state))).not.toContain('s3cr3t'))
    expect(JSON.stringify(client.getQueryCache().getAll().map((q) => q.state.data))).not.toContain('s3cr3t')
    // Opened again, it starts empty, with no error.
    await user.click(screen.getByRole('button', { name: 'Set material of c' }))
    dialog = await screen.findByRole('dialog', { name: 'Material of c' })
    expect(within(dialog).getByLabelText('Access key ID')).toHaveValue('')
    expect(within(dialog).getByLabelText('Secret access key')).toHaveValue('')
    expect(within(dialog).queryByRole('alert')).not.toBeInTheDocument()
  })

  it('a refused delete shows the runs that use it and keeps the row', async () => {
    const user = userEvent.setup()
    const refusal = 'credential c is in use by live Runs (ns/r1): wait for them to end or stop them, then delete it'
    const f = routes({ 'DELETE /api/credentials/c': { status: 409, body: { error: refusal, runs: ['ns/r1'] } } })
    renderApp('/cluster/credentials')
    await user.click(await screen.findByRole('button', { name: 'Delete c' }))
    const dialog = await screen.findByRole('dialog', { name: 'Delete credential c?' })
    expect(within(dialog).getByText('Pipelines that name it become invalid. Live runs that use it must end first.')).toBeInTheDocument()
    await user.click(within(dialog).getByRole('button', { name: 'Delete' }))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent('ns/r1')
    expect(f.callsTo('DELETE /api/credentials/c')).toHaveLength(1)
    expect(screen.getByRole('dialog', { name: 'Delete credential c?' })).toBeInTheDocument()
    // The row stays (behind the open dialog, so hidden from the accessibility tree).
    expect(within(screen.getByRole('main', { hidden: true })).getByRole('cell', { name: 'c', hidden: true })).toBeInTheDocument()
  })

  it('opens the material dialog when the answer carries a note', async () => {
    const user = userEvent.setup()
    const note = 'source type changed: write material again'
    const f = routes({
      'PUT /api/credentials/c': {
        body: { ...awsCred, source: { type: 'aws-assume-role', roleARN: 'arn:aws:iam::1:role/x', region: 'eu-west-2' }, warning: undefined, note },
      },
    })
    renderApp('/cluster/credentials')
    await user.click(await screen.findByRole('button', { name: 'Edit c' }))
    const dialog = await screen.findByRole('dialog')
    await pick(dialog, 'Source', 'aws-assume-role')
    await user.type(within(dialog).getByLabelText('Role ARN'), 'arn:aws:iam::1:role/x')
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(f.callsTo('PUT /api/credentials/c')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('PUT /api/credentials/c')[0].body!).source).toEqual({ type: 'aws-assume-role', roleARN: 'arn:aws:iam::1:role/x', region: 'eu-west-2' })
    expect(await screen.findByText(note)).toBeInTheDocument()
    expect(await screen.findByRole('dialog', { name: 'Material of c' })).toBeInTheDocument()
  })
})
