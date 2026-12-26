import { cleanup, screen, within } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { NodeClassList, NodeClassSummary } from '../../lib/types'
import { renderApp } from '../../test/render'
import { FakeEventSource, mockFetch } from '../../test/server'

const asOf = '2026-12-25T12:00:00Z'

const base = (name: string, counts: Partial<NodeClassSummary>): NodeClassSummary => ({ name, description: '', resources: {}, ...counts })

const list: NodeClassList = {
  nodeClasses: [
    base('gpu-l4', { nodes: 2, ready: 1, gpus: 2, oldestNodeCreatedAt: '2026-12-25T08:00:00Z', busyNodes: 0, idleSince: '2026-12-25T11:18:00Z' }),
    base('fpga', { nodes: 1, ready: 1, gpus: 0, extendedResources: { 'example.com/fpga': 2 }, busyNodes: 0, idleSince: null }),
    base('spot', { nodes: 3, ready: 3, gpus: 0, busyNodes: 1, idleSince: null }),
    base('none', { nodes: 0, ready: 0, gpus: 0, busyNodes: 0, idleSince: null }),
  ],
  otherNodes: 4,
  nodesAsOf: asOf,
}

function serve(body: NodeClassList) {
  mockFetch({
    'GET /api/projects': { body: [] },
    'GET /api/ping': { body: { version: 'v1.2.3' } },
    'GET /api/nodeclasses': { body },
  })
}

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

async function cells(name: string): Promise<(string | null)[]> {
  const row = (await screen.findByText(name)).closest('tr')!
  return within(row).getAllByRole('cell').map((c) => c.textContent)
}

describe('node classes', () => {
  it('shows the nodes of each class, their GPUs and since when they are idle', async () => {
    serve(list)
    renderApp('/cluster/node-classes')
    expect((await cells('gpu-l4')).slice(4)).toEqual(['2 (1 ready)', '2', '42m ago'])
    expect((await cells('fpga')).slice(4)).toEqual(['1', 'example.com/fpga 2', 'unknown'])
    expect((await cells('spot')).slice(4)).toEqual(['3', '—', 'in use (1 of 3)'])
    expect((await cells('none')).slice(4)).toEqual(['0', '—', '—'])
    expect((await cells('(other)')).slice(4)).toEqual(['4', '', ''])
  })

  it('says why the nodes are not known and still lists the classes', async () => {
    serve({ nodeClasses: [base('gpu-l4', {})], nodesMessage: 'the console may not list nodes' })
    renderApp('/cluster/node-classes')
    expect((await cells('gpu-l4')).slice(4)).toEqual(['—', '—', '—'])
    expect(screen.getByText('the console may not list nodes')).toBeTruthy()
    expect(screen.queryByText('(other)')).toBeNull()
  })
})
