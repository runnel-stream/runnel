import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, renderHook, waitFor } from '@testing-library/react'
import { createElement, type ReactNode } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { onBundleRevision, useProjectEvents } from './events'
import { keys, useEnv, useHistoryLogs, useProjects, useRun } from './queries'
import { FakeEventSource, mockFetch } from '../test/server'
import type { EnvView, ProjectSummary, RunDetail } from './types'

function view(namespace: string): EnvView {
  return {
    namespace,
    phase: 'Ready',
    bundle: { revision: 1, appliedRevision: 1, objects: [], conditions: [] },
    pipelines: [],
    queues: [],
    runs: [],
  }
}

const projects: ProjectSummary[] = [
  { name: 'p', environments: [{ name: 'dev', namespace: 'p-dev', phase: 'Ready', message: '', appliedRevision: 1 }] },
]

function run(phase: string): RunDetail {
  return {
    v: 1, uid: 'u1', name: 'r1', namespace: 'p-dev', pipeline: 'pl', phase, startedBy: { via: 'console' },
    recordedAt: '2026-12-14T10:00:00Z', final: false, full: true, bytes: 0, live: true,
  }
}

function setup() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const wrapper = ({ children }: { children: ReactNode }) => createElement(QueryClientProvider, { client }, children)
  return { client, wrapper }
}

// tick advances fake time by ms, letting promises settle between timers.
const tick = (ms: number) => act(() => vi.advanceTimersByTimeAsync(ms))

beforeEach(() => {
  FakeEventSource.install()
})

afterEach(() => {
  cleanup()
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('useProjectEvents', () => {
  it('opens one stream for the project, shared by a second mount', () => {
    mockFetch({})
    const { wrapper } = setup()
    const a = renderHook(() => useProjectEvents('p'), { wrapper })
    const b = renderHook(() => useProjectEvents('p'), { wrapper })
    expect(FakeEventSource.instances).toHaveLength(1)
    expect(FakeEventSource.latest().url).toBe(new URL('api/events?project=p', document.baseURI).href)
    a.unmount()
    expect(FakeEventSource.latest().readyState).not.toBe(FakeEventSource.CLOSED)
    b.unmount()
    expect(FakeEventSource.latest().readyState).toBe(FakeEventSource.CLOSED)
  })

  it('writes the snapshot and project events into the cache', async () => {
    const f = mockFetch({})
    const { client, wrapper } = setup()
    renderHook(() => useProjectEvents('p'), { wrapper })
    const es = FakeEventSource.latest()
    act(() => {
      es.open()
      es.emit('snapshot', { projects, project: 'p', environments: [{ project: 'p', env: 'dev', view: view('p-dev') }] })
    })
    expect(client.getQueryData(keys.projects())).toEqual(projects)
    expect(client.getQueryData(keys.env('p', 'dev'))).toEqual(view('p-dev'))
    const more = [...projects, { name: 'q', environments: [] }]
    act(() => es.emit('project', more))
    expect(client.getQueryData(keys.projects())).toEqual(more)
    expect(f.calls).toHaveLength(0)
    const { result } = renderHook(() => useProjects(), { wrapper })
    expect(result.current.data).toEqual(more)
  })

  it('an env event updates useEnv data without a fetch', async () => {
    const f = mockFetch({ 'GET /api/envs/p/dev': { body: view('first') } })
    const { wrapper } = setup()
    const { result } = renderHook(() => (useProjectEvents('p'), useEnv('p', 'dev')), { wrapper })
    await waitFor(() => expect(result.current.data?.namespace).toBe('first'))
    expect(f.calls).toHaveLength(1)
    act(() => {
      FakeEventSource.latest().open()
      FakeEventSource.latest().emit('env', { project: 'p', env: 'dev', view: view('second') })
    })
    await waitFor(() => expect(result.current.data?.namespace).toBe('second'))
    expect(f.calls).toHaveLength(1)
  })

  it('reconnects with backoff after an error and refetches on reopen', async () => {
    vi.useFakeTimers()
    const f = mockFetch({ 'GET /api/envs/p/dev': { body: view('p-dev') } })
    const { wrapper } = setup()
    const { result } = renderHook(() => ({ ev: useProjectEvents('p'), env: useEnv('p', 'dev') }), { wrapper })
    await tick(0)
    expect(result.current.env.data?.namespace).toBe('p-dev')
    expect(f.calls).toHaveLength(1)
    const first = FakeEventSource.latest()
    act(() => first.open())
    expect(result.current.ev.state).toBe('open')

    act(() => first.fail())
    expect(result.current.ev.state).toBe('reconnecting')
    expect(first.readyState).toBe(FakeEventSource.CLOSED)
    await tick(999)
    expect(FakeEventSource.instances).toHaveLength(1)
    await tick(1)
    expect(FakeEventSource.instances).toHaveLength(2)

    // A second failure before it opens waits 2 s, then 4 s.
    act(() => FakeEventSource.latest().fail())
    await tick(1999)
    expect(FakeEventSource.instances).toHaveLength(2)
    await tick(1)
    expect(FakeEventSource.instances).toHaveLength(3)
    act(() => FakeEventSource.latest().fail())
    await tick(3999)
    expect(FakeEventSource.instances).toHaveLength(3)
    await tick(1)
    expect(FakeEventSource.instances).toHaveLength(4)

    expect(f.calls).toHaveLength(1)
    act(() => FakeEventSource.latest().open())
    expect(result.current.ev.state).toBe('open')
    await tick(0)
    expect(f.calls).toHaveLength(2)

    // Opened again, the delay starts over at 1 s.
    act(() => FakeEventSource.latest().fail())
    await tick(1000)
    expect(FakeEventSource.instances).toHaveLength(5)
  })

  it('caps the backoff at 30 s', async () => {
    vi.useFakeTimers()
    mockFetch({})
    const { wrapper } = setup()
    renderHook(() => useProjectEvents('p'), { wrapper })
    for (const delay of [1000, 2000, 4000, 8000, 16000, 30000, 30000]) {
      const n = FakeEventSource.instances.length
      act(() => FakeEventSource.latest().fail())
      await tick(delay - 1)
      expect(FakeEventSource.instances).toHaveLength(n)
      await tick(1)
      expect(FakeEventSource.instances).toHaveLength(n + 1)
    }
  })

  it('an env event marks stale the runs of that environment', async () => {
    const f = mockFetch({ 'GET /api/envs/p/dev': { body: view('p-dev') } })
    const { client, wrapper } = setup()
    renderHook(() => useProjectEvents('p'), { wrapper })
    client.setQueryData(keys.runs({ project: 'p', env: 'dev' }), { pages: [], pageParams: [] })
    client.setQueryData(keys.runs({ project: 'p', env: 'prod' }), { pages: [], pageParams: [] })
    client.setQueryData(keys.runs({}), { pages: [], pageParams: [] })
    client.setQueryData(keys.run('p', 'dev', 'r1'), run('running'))
    act(() => FakeEventSource.latest().emit('env', { project: 'p', env: 'dev', view: view('p-dev') }))
    const stale = (k: readonly unknown[]) => client.getQueryState(k)?.isInvalidated
    expect(stale(keys.runs({ project: 'p', env: 'dev' }))).toBe(true)
    expect(stale(keys.runs({}))).toBe(true)
    expect(stale(keys.runs({ project: 'p', env: 'prod' }))).toBe(false)
    expect(stale(keys.run('p', 'dev', 'r1'))).toBe(true)
    expect(f.calls).toHaveLength(0)
  })

  it('an env event leaves a run’s node reads alone: a held log is not read again', async () => {
    const logs = 'GET /api/envs/p/dev/runs/r1/logs'
    const f = mockFetch({ [logs]: { body: { source: 'history', node: 'n', attempt: 1, slot: '0', lines: [], next: 0 } } })
    const { client, wrapper } = setup()
    const { result } = renderHook(() => (useProjectEvents('p'), useHistoryLogs('p', 'dev', 'r1', { node: 'n', attempt: 1 })), { wrapper })
    await waitFor(() => expect(result.current.isSuccess).toBe(true))
    expect(f.callsTo(logs)).toHaveLength(1)
    act(() => FakeEventSource.latest().emit('env', { project: 'p', env: 'dev', view: view('p-dev') }))
    expect(client.getQueryState(keys.historyLogs('p', 'dev', 'r1', { node: 'n', attempt: 1 }))?.isInvalidated).toBe(false)
    await new Promise((r) => setTimeout(r, 20))
    expect(f.callsTo(logs)).toHaveLength(1)
  })
})

describe('onBundleRevision', () => {
  it('hears the bundle revision of its environment from snapshots and env events', () => {
    mockFetch({})
    const { wrapper } = setup()
    renderHook(() => useProjectEvents('p'), { wrapper })
    const es = FakeEventSource.latest()
    const heard: number[] = []
    const off = onBundleRevision('p', 'dev', (r) => heard.push(r))
    const at = (revision: number) => ({ ...view('p-dev'), bundle: { ...view('p-dev').bundle, revision } })
    act(() => {
      es.emit('snapshot', { projects, project: 'p', environments: [{ project: 'p', env: 'dev', view: at(3) }] })
      es.emit('env', { project: 'p', env: 'dev', view: at(4) })
      es.emit('env', { project: 'p', env: 'other', view: at(9) })
      es.emit('env', { project: 'p', env: 'dev', view: null })
    })
    expect(heard).toEqual([3, 4])
    off()
    act(() => es.emit('env', { project: 'p', env: 'dev', view: at(5) }))
    expect(heard).toEqual([3, 4])
  })
})

describe('useRun live', () => {
  it('refetches at most once a second on env events', async () => {
    vi.useFakeTimers()
    const f = mockFetch({ 'GET /api/envs/p/dev/runs/r1': { body: run('running') } })
    const { wrapper } = setup()
    const { result } = renderHook(() => (useProjectEvents('p'), useRun('p', 'dev', 'r1', { live: true })), { wrapper })
    await tick(0)
    expect(result.current.data?.phase).toBe('running')
    const runCalls = () => f.callsTo('GET /api/envs/p/dev/runs/r1').length
    expect(runCalls()).toBe(1)
    await tick(1000)

    const es = FakeEventSource.latest()
    for (let i = 0; i < 5; i++) {
      act(() => es.emit('env', { project: 'p', env: 'dev', view: view('p-dev') }))
      await tick(40)
    }
    expect(runCalls()).toBe(2)
    // Another environment's events do not count.
    act(() => es.emit('env', { project: 'p', env: 'prod', view: view('p-prod') }))
    // The events after the first are folded into one fetch a second later.
    await tick(800)
    expect(runCalls()).toBe(3)
    await tick(1000)
    expect(runCalls()).toBe(3)
  })

  it('polls every 3 s and stops once the run has ended', async () => {
    vi.useFakeTimers()
    let phase = 'running'
    const f = mockFetch({ 'GET /api/envs/p/dev/runs/r1': () => ({ body: run(phase) }) })
    const { wrapper } = setup()
    const { result } = renderHook(() => useRun('p', 'dev', 'r1', { live: true }), { wrapper })
    await tick(0)
    expect(f.calls).toHaveLength(1)
    expect(result.current.data?.phase).toBe('running')
    await tick(3000)
    expect(f.calls).toHaveLength(2)
    phase = 'Succeeded'
    await tick(3000)
    expect(f.calls).toHaveLength(3)
    await tick(50)
    expect(result.current.data?.phase).toBe('Succeeded')
    await tick(9000)
    expect(f.calls).toHaveLength(3)
  })

  it('an ended run is not read again on events', async () => {
    vi.useFakeTimers()
    const f = mockFetch({ 'GET /api/envs/p/dev/runs/r1': { body: run('failed') } })
    const { wrapper } = setup()
    const { result } = renderHook(() => (useProjectEvents('p'), useRun('p', 'dev', 'r1', { live: true })), { wrapper })
    await tick(50)
    expect(result.current.data?.phase).toBe('failed')
    act(() => FakeEventSource.latest().emit('env', { project: 'p', env: 'dev', view: view('p-dev') }))
    await tick(5000)
    expect(f.calls).toHaveLength(1)
  })

  it('does not poll without live', async () => {
    vi.useFakeTimers()
    const f = mockFetch({ 'GET /api/envs/p/dev/runs/r1': { body: run('running') } })
    const { wrapper } = setup()
    renderHook(() => useRun('p', 'dev', 'r1'), { wrapper })
    await tick(10000)
    expect(f.calls).toHaveLength(1)
  })
})
