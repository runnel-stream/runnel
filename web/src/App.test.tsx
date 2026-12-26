import { act, cleanup, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { ProjectSummary } from './lib/types'
import { location, renderApp } from './test/render'
import { FakeEventSource, mockFetch } from './test/server'

const env = (name: string, phase: string) => ({ name, namespace: `p-${name}`, phase, message: '', appliedRevision: 1 })

const projects: ProjectSummary[] = [
  { name: 'p', environments: [env('dev', 'Ready'), env('staging', 'Creating'), env('prod', 'Failed')] },
  { name: 'q', environments: [] },
]

beforeEach(() => {
  FakeEventSource.install()
  mockFetch({
    'GET /api/projects': { body: projects },
    'GET /api/ping': { body: { version: 'v1.2.3' } },
    'GET /api/nodeclasses': {
      body: { nodeClasses: [{ name: 'small', description: 'For light work', resources: { requests: { cpu: '250m', memory: '256Mi' } } }] },
    },
  })
})

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('project redirect', () => {
  it('goes to the last-used environment', async () => {
    localStorage.setItem('runnel.env.p', 'staging')
    renderApp('/projects/p')
    await waitFor(() => expect(location()).toBe('/projects/p/staging'))
  })

  it('goes to the first environment when none was used', async () => {
    renderApp('/projects/p')
    await waitFor(() => expect(location()).toBe('/projects/p/dev'))
  })

  it('goes to the first environment when the last-used one is gone', async () => {
    localStorage.setItem('runnel.env.p', 'removed')
    renderApp('/projects/p')
    await waitFor(() => expect(location()).toBe('/projects/p/dev'))
  })

  it('remembers the environment shown', async () => {
    renderApp('/projects/p/prod')
    await screen.findByRole('tab', { name: 'Home', selected: true })
    expect(localStorage.getItem('runnel.env.p')).toBe('prod')
  })
})

describe('environment switcher', () => {
  it('lists every environment with its phase and keeps the tab', async () => {
    const user = userEvent.setup()
    renderApp('/projects/p/dev?tab=runs')
    await screen.findByRole('tab', { name: 'Runs', selected: true })
    await user.click(screen.getByRole('button', { name: /environment: dev/i }))
    const menu = await screen.findByRole('menu')
    const items = within(menu).getAllByRole('menuitemradio')
    expect(items.map((i) => i.textContent)).toEqual(['devReady', 'stagingCreating', 'prodFailed'])
    await user.click(items[2])
    await waitFor(() => expect(location()).toBe('/projects/p/prod?tab=runs'))
  })

  it('opens on the home tab by default and switches tabs in the URL', async () => {
    const user = userEvent.setup()
    renderApp('/projects/p/dev')
    await screen.findByRole('tab', { name: 'Home', selected: true })
    await user.click(screen.getByRole('tab', { name: 'Secrets' }))
    await waitFor(() => expect(location()).toBe('/projects/p/dev?tab=secrets'))
    expect(screen.getByRole('tab', { name: 'Secrets', selected: true })).toBeInTheDocument()
  })
})

describe('theme', () => {
  async function pick(user: ReturnType<typeof userEvent.setup>, current: string, next: string) {
    await user.click(screen.getByRole('button', { name: `Theme: ${current}` }))
    await user.click(await screen.findByRole('menuitemradio', { name: next }))
  }

  it('sets .dark on <html> and keeps the choice', async () => {
    const user = userEvent.setup()
    renderApp('/')
    await pick(user, 'System', 'Dark')
    expect(document.documentElement).toHaveClass('dark')
    expect(localStorage.getItem('runnel.theme')).toBe('dark')
    await pick(user, 'Dark', 'Light')
    expect(document.documentElement).not.toHaveClass('dark')
    expect(localStorage.getItem('runnel.theme')).toBe('light')
  })

  it('can be changed from the folded sidebar', async () => {
    const user = userEvent.setup()
    renderApp('/projects/p/dev')
    await screen.findByRole('tab', { name: 'Home', selected: true })
    expect(screen.getByRole('complementary')).toHaveAttribute('data-folded', 'true')
    await pick(user, 'System', 'Dark')
    expect(document.documentElement).toHaveClass('dark')
  })
})

describe('sidebar folding', () => {
  const sidebar = () => screen.getAllByRole('complementary')[0]

  it('is wide outside a project and folded inside one', async () => {
    const user = userEvent.setup()
    renderApp('/')
    expect(sidebar()).toHaveAttribute('data-folded', 'false')
    expect(screen.getByRole('link', { name: 'Projects' })).toHaveTextContent('Projects')
    await user.click(screen.getByRole('link', { name: 'Projects' }))
    await user.click(await within(screen.getByRole('navigation', { name: 'Projects' })).findByRole('link', { name: /^p\s*\d+$/ }))
    await screen.findByRole('tab', { name: 'Home', selected: true })
    expect(sidebar()).toHaveAttribute('data-folded', 'true')
  })

  it('follows the toggle until the user enters or leaves a project', async () => {
    const user = userEvent.setup()
    renderApp('/projects/p/dev')
    await screen.findByRole('tab', { name: 'Home', selected: true })
    await user.click(screen.getByRole('button', { name: 'Unfold sidebar' }))
    expect(sidebar()).toHaveAttribute('data-folded', 'false')
    // Another environment is still inside the project: the choice holds.
    await user.click(screen.getByRole('tab', { name: 'Runs' }))
    expect(sidebar()).toHaveAttribute('data-folded', 'false')
    // Leaving the project brings back the default (wide) ...
    await user.click(screen.getByRole('link', { name: 'Dashboard' }))
    expect(sidebar()).toHaveAttribute('data-folded', 'false')
    await user.click(screen.getByRole('button', { name: 'Fold sidebar' }))
    expect(sidebar()).toHaveAttribute('data-folded', 'true')
    // ... and entering one again folds it, whatever was chosen outside.
    await user.click(screen.getByRole('link', { name: 'Projects' }))
    await user.click(await within(screen.getByRole('navigation', { name: 'Projects' })).findByRole('link', { name: /^p\s*\d+$/ }))
    await screen.findByRole('tab', { name: 'Home', selected: true })
    expect(sidebar()).toHaveAttribute('data-folded', 'true')
  })
})

describe('shell', () => {
  it('leaves its mark to the page that frames it', async () => {
    renderApp('/')
    const side = () => screen.getByRole('navigation', { name: 'Main' }).closest('aside') as HTMLElement
    expect(within(side()).getByRole('link', { name: 'Runnel' })).toBeInTheDocument()
    cleanup()
    const spy = vi.spyOn(window, 'parent', 'get').mockReturnValue({ postMessage: () => {} } as unknown as Window)
    try {
      renderApp('/')
      expect(within(side()).queryByRole('link', { name: 'Runnel' })).toBeNull()
      expect(within(side()).getByRole('link', { name: 'Dashboard' })).toBeInTheDocument()
    } finally {
      spy.mockRestore()
    }
  })

  it('centres the icons of a folded sidebar and marks the active one', async () => {
    renderApp('/projects/p/dev')
    await screen.findByRole('tab', { name: 'Home', selected: true })
    const main = within(screen.getByRole('navigation', { name: 'Main' }))
    const projects = main.getByRole('link', { name: 'Projects' })
    expect(projects).toHaveClass('flex', 'justify-center', 'bg-secondary')
    expect(main.getByRole('link', { name: 'Dashboard' })).toHaveClass('justify-center', 'text-muted-foreground')
    // The class is a list of names, not the text of a function.
    expect(projects.className).not.toMatch(/=>|isActive/)
  })

  it('shows a not-found state for an unknown project inside the shell', async () => {
    renderApp('/projects/nope/dev')
    expect(await screen.findByText('Project not found')).toBeInTheDocument()
    expect(screen.getByRole('navigation', { name: 'Main' })).toBeInTheDocument()
  })

  it('shows a not-found state for an unknown environment', async () => {
    renderApp('/projects/p/qa')
    expect(await screen.findByText('Environment not found')).toBeInTheDocument()
  })

  it('says a project has no environments', async () => {
    renderApp('/projects/q')
    expect(await screen.findByText('No environments')).toBeInTheDocument()
  })

  it.each(['/projects/p/dev/pipelines/etl', '/projects/p/dev/pipelines/etl/runs/uid-1'])('renders %s without the sidebar', async (path) => {
    renderApp(path)
    expect(await screen.findByText('etl')).toBeInTheDocument()
    expect(screen.queryByRole('navigation', { name: 'Main' })).not.toBeInTheDocument()
  })

  it('lists projects in the secondary sidebar on project routes', async () => {
    renderApp('/projects')
    const side = await screen.findByRole('navigation', { name: 'Projects' })
    expect(await within(side).findByRole('link', { name: /^p/ })).toHaveAttribute('href', '/projects/p')
    expect(within(side.parentElement!).getByRole('button', { name: 'New project' })).toBeInTheDocument()
  })

  it('has no secondary sidebar on the dashboard', async () => {
    renderApp('/')
    await screen.findByRole('navigation', { name: 'Main' })
    expect(screen.queryByRole('navigation', { name: 'Projects' })).not.toBeInTheDocument()
  })

  it('shows the console version and the stream state in the footer', async () => {
    renderApp('/projects/p/dev')
    expect(await screen.findByText('v1.2.3')).toBeInTheDocument()
    expect(FakeEventSource.latest().url).toContain('api/events?project=p')
    expect(screen.queryByText('Reconnecting')).not.toBeInTheDocument()
    act(() => FakeEventSource.latest().fail())
    expect(await screen.findByText('Reconnecting')).toBeInTheDocument()
  })
})

describe('cluster', () => {
  it('lists node classes and reaches the History tab from the tab list', async () => {
    const user = userEvent.setup()
    renderApp('/cluster/node-classes')
    expect(await screen.findByText('small')).toBeInTheDocument()
    expect(screen.getByText('For light work')).toBeInTheDocument()
    await user.click(screen.getByRole('tab', { name: 'History' }))
    await waitFor(() => expect(location()).toBe('/cluster/history'))
    expect(await screen.findByRole('textbox', { name: 'SQL' })).toBeInTheDocument()
    expect(screen.getByRole('region', { name: 'Views' })).toBeInTheDocument()
    expect(screen.queryByText('Coming in a later version')).not.toBeInTheDocument()
  })

  it('opens /cluster on its first tab', async () => {
    renderApp('/cluster')
    await waitFor(() => expect(location()).toBe('/cluster/credentials'))
  })
})
