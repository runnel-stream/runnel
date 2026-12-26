import { cleanup, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { ProjectSummary } from '../lib/types'
import { location, renderApp } from '../test/render'
import { FakeEventSource, mockFetch, type Route } from '../test/server'

const env = (name: string, phase: string, live = 0) => ({
  name,
  namespace: `p-${name}`,
  phase,
  message: '',
  appliedRevision: 1,
  liveRuns: Array.from({ length: live }, (_, i) => ({ name: `r${i}`, pipeline: 'etl', phase: 'Running' })),
})

const projects: ProjectSummary[] = [
  { name: 'alpha', environments: [env('dev', 'Ready', 2), env('prod', 'Creating', 1)] },
  { name: 'beta', environments: [] },
]

function routes(over: Record<string, Route> = {}) {
  return mockFetch({
    'GET /api/ping': { body: { version: 'v1' } },
    'GET /api/projects': { body: projects },
    'GET /api/nodeclasses': { body: { nodeClasses: [{ name: 'small', description: 'Light', resources: {} }, { name: 'big', description: '', resources: {} }] } },
    ...over,
  })
}

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('projects page', () => {
  it('shows a card per project with its environments, phases and live runs', async () => {
    routes()
    renderApp('/projects')
    const main = screen.getByRole('main')
    const alpha = await within(main).findByRole('link', { name: /alpha/ })
    expect(alpha).toHaveAttribute('href', '/projects/alpha')
    expect(within(alpha).getByText('dev')).toBeInTheDocument()
    expect(within(alpha).getByText('Ready')).toBeInTheDocument()
    expect(within(alpha).getByText('Creating')).toBeInTheDocument()
    expect(within(alpha).getByText('3 live runs')).toBeInTheDocument()
    const beta = within(main).getByRole('link', { name: /beta/ })
    expect(within(beta).getByText('No environments')).toBeInTheDocument()
  })

  it('shows the empty state with the create button on an empty install', async () => {
    routes({ 'GET /api/projects': { body: [] } })
    renderApp('/projects')
    const main = screen.getByRole('main')
    expect(await within(main).findByText('No projects yet')).toBeInTheDocument()
    expect(within(main).getAllByRole('button', { name: /new project/i }).length).toBeGreaterThan(0)
  })

  it('shows an error with retry', async () => {
    routes({ 'GET /api/projects': { status: 500, body: { error: 'cannot list' } } })
    renderApp('/projects')
    const main = screen.getByRole('main')
    expect(await within(main).findByRole('alert')).toHaveTextContent('cannot list')
    expect(within(main).getByRole('button', { name: 'Retry' })).toBeInTheDocument()
  })

  it('creates a project with its first environment and node class, then opens it', async () => {
    const user = userEvent.setup()
    const f = routes({ 'POST /api/projects': { status: 201, body: { name: 'gamma', environments: [] } } })
    renderApp('/projects')
    const main = screen.getByRole('main')
    await within(main).findByRole('link', { name: /alpha/ })
    await user.click(within(main).getByRole('button', { name: 'New project' }))
    const dialog = await screen.findByRole('dialog')
    await user.type(within(dialog).getByLabelText('Name'), 'gamma')
    const envInput = within(dialog).getByLabelText('First environment')
    await user.clear(envInput)
    await user.type(envInput, 'staging')
    await user.click(within(dialog).getByRole('combobox', { name: 'Node class' }))
    await user.click(await screen.findByRole('option', { name: 'small' }))
    await user.click(within(dialog).getByRole('button', { name: 'Create' }))
    await waitFor(() => expect(location()).toMatch(/^\/projects\/gamma/))
    const posts = f.callsTo('POST /api/projects')
    expect(posts).toHaveLength(1)
    expect(JSON.parse(posts[0].body!)).toEqual({ name: 'gamma', environments: [{ name: 'staging', nodeClass: 'small' }] })
  })

  it('creates a project without an environment when the field is empty', async () => {
    const user = userEvent.setup()
    const f = routes({ 'POST /api/projects': { status: 201, body: { name: 'delta', environments: [] } } })
    renderApp('/projects')
    const main = screen.getByRole('main')
    await within(main).findByRole('link', { name: /alpha/ })
    await user.click(within(main).getByRole('button', { name: 'New project' }))
    const dialog = await screen.findByRole('dialog')
    await user.type(within(dialog).getByLabelText('Name'), 'delta')
    await user.clear(within(dialog).getByLabelText('First environment'))
    await user.click(within(dialog).getByRole('button', { name: 'Create' }))
    await waitFor(() => expect(f.callsTo('POST /api/projects')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('POST /api/projects')[0].body!)).toEqual({ name: 'delta', environments: [] })
  })

  it('refuses a name that is not a DNS label, with the reason', async () => {
    const user = userEvent.setup()
    const f = routes()
    renderApp('/projects')
    const main = screen.getByRole('main')
    await within(main).findByRole('link', { name: /alpha/ })
    await user.click(within(main).getByRole('button', { name: 'New project' }))
    const dialog = await screen.findByRole('dialog')
    await user.type(within(dialog).getByLabelText('Name'), 'My_Project')
    expect(within(dialog).getByText(/lowercase letters, digits and "-"/)).toBeInTheDocument()
    expect(within(dialog).getByRole('button', { name: 'Create' })).toBeDisabled()
    await user.clear(within(dialog).getByLabelText('Name'))
    await user.type(within(dialog).getByLabelText('Name'), 'ok-name')
    const envInput = within(dialog).getByLabelText('First environment')
    await user.clear(envInput)
    await user.type(envInput, '-dev')
    expect(within(dialog).getByText(/start and end with a letter or digit/)).toBeInTheDocument()
    expect(within(dialog).getByRole('button', { name: 'Create' })).toBeDisabled()
    await user.keyboard('{Enter}')
    expect(f.callsTo('POST /api/projects')).toHaveLength(0)
  })
})
