import { QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom'
import type { GraphView } from '../../lib/types'
import { testQueryClient } from '../../test/render'
import { mockFetch } from '../../test/server'
import { EnvGraph } from './EnvGraph'

const graph: GraphView = {
  environments: [
    {
      name: 'dev',
      nodes: [
        { id: 'etl/read', kind: 'node', pipeline: 'etl', label: 'read', phase: 'Running', rill: 'http@1.0.0' },
        { id: 'etl/write', kind: 'node', pipeline: 'etl', label: 'write', phase: 'idle', image: 'ghcr.io/acme/write:3' },
        { id: 'queue/jobs', kind: 'queue', pipeline: 'etl', label: 'jobs', phase: 'idle' },
      ],
      edges: [
        { from: 'etl/read', to: 'etl/write' },
        { from: 'queue/jobs', to: 'etl/read' },
      ],
    },
    { name: 'prod', nodes: [], edges: [] },
  ],
}

function Where() {
  const { pathname } = useLocation()
  return <output data-testid="where">{pathname}</output>
}

function renderGraph(env = 'dev') {
  render(
    <QueryClientProvider client={testQueryClient()}>
      <MemoryRouter initialEntries={['/']}>
        <Routes>
          <Route path="*" element={<EnvGraph project="p" env={env} />} />
        </Routes>
        <Where />
      </MemoryRouter>
    </QueryClientProvider>,
  )
}

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('EnvGraph', () => {
  it('draws the pipelines’ nodes and the queues, and a click opens the pipeline', async () => {
    mockFetch({ 'GET /api/projects/p/graph': { body: graph } })
    renderGraph()
    const map = await screen.findByRole('group', { name: 'Graph of dev' })
    expect(within(map).getByText('etl')).toBeInTheDocument()
    expect(within(map).getByText('2 nodes')).toBeInTheDocument()
    expect(within(map).getByText('read')).toBeInTheDocument()
    expect(within(map).getByText('http@1.0.0')).toBeInTheDocument()
    expect(within(map).getByText('write:3')).toBeInTheDocument()
    expect(within(map).getByText('jobs')).toBeInTheDocument()
    expect(within(map).getByText('runs etl')).toBeInTheDocument()
    fireEvent.click(within(map).getByText('jobs'))
    expect(screen.getByTestId('where')).toHaveTextContent('/projects/p/dev/pipelines/etl')
    expect(screen.getByRole('link', { name: 'etl' })).toHaveAttribute('href', '/projects/p/dev/pipelines/etl')
  })

  it('says when the environment has nothing to draw', async () => {
    mockFetch({ 'GET /api/projects/p/graph': { body: graph } })
    renderGraph('prod')
    expect(await screen.findByText('Nothing to draw yet')).toBeInTheDocument()
  })

  it('shows an error state when the graph cannot be read', async () => {
    mockFetch({ 'GET /api/projects/p/graph': { status: 500, body: { error: 'list failed' } } })
    renderGraph()
    expect(await screen.findByText('The environment graph cannot be read')).toBeInTheDocument()
    expect(screen.getByText('list failed')).toBeInTheDocument()
  })
})
