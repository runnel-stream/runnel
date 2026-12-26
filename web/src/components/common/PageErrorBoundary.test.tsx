import { cleanup, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { navigateTo, renderApp } from '../../test/render'
import { FakeEventSource, mockFetch } from '../../test/server'

// The dashboard, made to throw when a test asks: its props carry a value
// that must not be shown.
const page = vi.hoisted(() => ({ fail: false }))
vi.mock('../../pages/Dashboard', async (importOriginal) => {
  const mod = await importOriginal<typeof import('../../pages/Dashboard')>()
  function Thrower({ secret }: { secret: string }): never {
    void secret
    throw new Error('cannot read properties of undefined (reading "phase")')
  }
  return {
    ...mod,
    Dashboard: () => (page.fail ? <Thrower secret="hunter2-SECRET" /> : <mod.Dashboard />),
  }
})

beforeEach(() => {
  FakeEventSource.install()
  page.fail = false
  mockFetch({ 'GET /api/projects': { body: [] }, 'GET /api/ping': { body: { version: 'v1' } } })
})

afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
})

describe('the page error boundary', () => {
  it('shows what went wrong drawing the page, the error’s message as text, and Reload', async () => {
    // React reports the caught error on the console; nothing to see here.
    vi.spyOn(console, 'error').mockImplementation(() => {})
    page.fail = true
    renderApp('/')
    expect(await screen.findByText('Something went wrong drawing this page.')).toBeInTheDocument()
    expect(screen.getByText('cannot read properties of undefined (reading "phase")')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Reload' })).toBeInTheDocument()
    expect(document.body.textContent).not.toContain('hunter2-SECRET')
    expect(document.body.textContent).not.toMatch(/at Thrower|\.tsx/)
  })

  it('reloads the page on Reload', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => {})
    const reload = vi.fn()
    vi.stubGlobal('location', { ...window.location, reload })
    page.fail = true
    renderApp('/')
    await userEvent.setup().click(await screen.findByRole('button', { name: 'Reload' }))
    expect(reload).toHaveBeenCalledTimes(1)
  })

  it('draws the next page again once the route changes', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => {})
    page.fail = true
    renderApp('/')
    await screen.findByText('Something went wrong drawing this page.')
    navigateTo('/projects')
    await waitFor(() => expect(screen.queryByText('Something went wrong drawing this page.')).not.toBeInTheDocument())
  })
})
