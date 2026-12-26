// renderApp renders the whole app at a hash path, inside a memory router
// and a fresh query client that does not retry. location() reads the
// router's current path and query; navigationType() how it got there
// (PUSH, REPLACE or POP).
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, render, screen } from '@testing-library/react'
import { MemoryRouter, useLocation, useNavigate, useNavigationType, type NavigateFunction } from 'react-router-dom'
import { App } from '../App'

export function testQueryClient(): QueryClient {
  return new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: 5000 }, mutations: { retry: false } } })
}

function LocationProbe() {
  const { pathname, search } = useLocation()
  const how = useNavigationType()
  return (
    <output data-testid="location" data-navigation={how} hidden>
      {pathname + search}
    </output>
  )
}

// The router's navigate of the app rendered last, for navigateTo.
let navigateRef: NavigateFunction | null = null

function NavigateProbe() {
  navigateRef = useNavigate()
  return null
}

// navigateTo moves the app rendered last to path, as a hash change or
// Back/Forward does: from outside whatever is on screen (an open dialog
// included).
export function navigateTo(path: string) {
  act(() => void navigateRef!(path))
}

export function location(): string {
  return screen.getByTestId('location').textContent ?? ''
}

export function navigationType(): string {
  return screen.getByTestId('location').getAttribute('data-navigation') ?? ''
}

export function renderApp(path: string, client: QueryClient = testQueryClient()) {
  return {
    client,
    ...render(
      <QueryClientProvider client={client}>
        <MemoryRouter initialEntries={[path]}>
          <App />
          <LocationProbe />
          <NavigateProbe />
        </MemoryRouter>
      </QueryClientProvider>,
    ),
  }
}
