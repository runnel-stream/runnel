import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, renderHook, waitFor } from '@testing-library/react'
import { createElement, type ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  keys,
  useAddEnvironment,
  useCreateProject,
  useDeletePipeline,
  useDeleteProject,
  useDeleteSecret,
  useEnv,
  useGraph,
  useNodeClasses,
  usePipeline,
  usePushItems,
  usePutSecret,
  useRemoveEnvironment,
  useRuns,
  useRunStats,
  useSecrets,
  useSpans,
  useStartRun,
  useStopRun,
} from './queries'
import { mockFetch } from '../test/server'

function setup() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const wrapper = ({ children }: { children: ReactNode }) => createElement(QueryClientProvider, { client }, children)
  return { client, wrapper }
}

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('keys', () => {
  it('nest an environment under its project', () => {
    expect(keys.run('p', 'e', 'r').slice(0, keys.runsOf('p', 'e').length)).toEqual(keys.runsOf('p', 'e'))
    expect(keys.env('p', 'e')).not.toEqual(keys.env('p', 'f'))
  })
})

describe('useRuns', () => {
  it('maps filters to the API parameters and pages by cursor', async () => {
    const f = mockFetch({
      'GET /api/runs': (req) => ({
        body: req.url.searchParams.get('cursor')
          ? { runs: [{ uid: 'b' }], next: '' }
          : { runs: [{ uid: 'a' }], next: 'CUR' },
      }),
    })
    const { wrapper } = setup()
    const { result } = renderHook(
      () =>
        useRuns({
          project: 'p', env: 'dev', pipeline: 'pl', phase: ['running', 'failed'], startedBy: 'queue',
          label: ['team=a', 'tier'], q: 'x y', from: '2026-12-01T00:00:00Z', to: '2026-12-02T00:00:00Z', limit: 20,
        }),
      { wrapper },
    )
    await waitFor(() => expect(result.current.data?.pages).toHaveLength(1))
    const q = f.calls[0].url.searchParams
    expect(q.get('project')).toBe('p')
    expect(q.get('env')).toBe('dev')
    expect(q.get('pipeline')).toBe('pl')
    expect(q.getAll('phase')).toEqual(['running', 'failed'])
    expect(q.get('startedBy')).toBe('queue')
    expect(q.getAll('label')).toEqual(['team=a', 'tier'])
    expect(q.get('q')).toBe('x y')
    expect(q.get('from')).toBe('2026-12-01T00:00:00Z')
    expect(q.get('to')).toBe('2026-12-02T00:00:00Z')
    expect(q.get('limit')).toBe('20')
    expect(q.has('cursor')).toBe(false)
    expect(result.current.hasNextPage).toBe(true)
    await act(() => result.current.fetchNextPage())
    expect(f.calls[1].url.searchParams.get('cursor')).toBe('CUR')
    await waitFor(() => expect(result.current.data?.pages.map((p) => p.runs[0].uid)).toEqual(['a', 'b']))
    expect(result.current.hasNextPage).toBe(false)
  })

  it('sends no empty parameters', async () => {
    const f = mockFetch({ 'GET /api/runs': { body: { runs: [], next: '' } } })
    const { wrapper } = setup()
    const { result } = renderHook(() => useRuns({ project: '', phase: [] }), { wrapper })
    await waitFor(() => expect(result.current.isSuccess).toBe(true))
    expect(f.calls[0].url.search).toBe('')
  })
})

describe('reads', () => {
  it('fetch their routes', async () => {
    const f = mockFetch({
      'GET /api/run-stats': { body: { perDay: [] } },
      'GET /api/envs/p/e/pipelines/pl': { body: { object: {}, valid: null } },
      'GET /api/envs/p/e/secrets': { body: { secrets: ['a'] } },
      'GET /api/nodeclasses': { body: { nodeClasses: [] } },
      'GET /api/projects/p/graph': { body: { environments: [] } },
    })
    const { wrapper } = setup()
    const { result } = renderHook(
      () => [
        useRunStats({ project: 'p', from: '2026-12-01T00:00:00Z' }),
        usePipeline('p', 'e', 'pl'),
        useSecrets('p', 'e'),
        useNodeClasses(),
        useGraph('p'),
      ],
      { wrapper },
    )
    await waitFor(() => expect(result.current.every((r) => r.isSuccess)).toBe(true))
    expect(f.callsTo('GET /api/run-stats?project=p&from=2026-12-01T00%3A00%3A00Z')).toHaveLength(1)
    expect(result.current[2].data).toEqual({ secrets: ['a'] })
  })

  it('encode path segments and wait for their arguments', async () => {
    const f = mockFetch({ 'GET /api/envs/a%2Fb/e': { body: {} } })
    const { wrapper } = setup()
    const { result } = renderHook(() => [useEnv('a/b', 'e'), useEnv('p', undefined)], { wrapper })
    await waitFor(() => expect(result.current[0].isSuccess).toBe(true))
    expect(f.calls).toHaveLength(1)
    expect(result.current[1].fetchStatus).toBe('idle')
  })
})

describe('mutations', () => {
  it('send their requests and invalidate what they change', async () => {
    const f = mockFetch({
      'POST /api/envs/p/e/runs': { status: 201, body: { name: 'pl-1' } },
      'POST /api/envs/p/e/runs/r1/stop': { body: { name: 'r1', phase: 'Running', stopped: true, message: '' } },
      'POST /api/projects': { status: 201, body: { name: 'n', environments: [] } },
      'DELETE /api/projects/n': { status: 202 },
      'POST /api/projects/p/environments': { status: 202 },
      'DELETE /api/projects/p/environments/e': { status: 202 },
      'PUT /api/envs/p/e/secrets/s': { status: 204 },
      'DELETE /api/envs/p/e/secrets/s': { status: 204 },
      'POST /api/envs/p/e/queues/q/items': { body: { results: [{ id: '1', result: 'created' }] } },
      'DELETE /api/envs/p/e/bundle/pipeline/pl?wait=60': {
        body: { revision: 2, applied: true, message: '', valid: null, validMessage: '' },
      },
    })
    const { client, wrapper } = setup()
    const seed = (k: readonly unknown[]) => client.setQueryData(k, {})
    const stale = (k: readonly unknown[]) => client.getQueryState(k)?.isInvalidated
    for (const k of [
      keys.projects(), keys.env('p', 'e'), keys.runs({ project: 'p' }), keys.run('p', 'e', 'r1'),
      keys.secrets('p', 'e'), keys.pipeline('p', 'e', 'pl'), keys.graph('p'),
    ]) seed(k)

    const { result } = renderHook(
      () => ({
        start: useStartRun(), stop: useStopRun(), create: useCreateProject(), del: useDeleteProject(),
        addEnv: useAddEnvironment(), rmEnv: useRemoveEnvironment(), put: usePutSecret(), delSecret: useDeleteSecret(),
        push: usePushItems(), delPipeline: useDeletePipeline(),
      }),
      { wrapper },
    )
    const m = () => result.current

    await act(() => m().start.mutateAsync({ project: 'p', env: 'e', pipeline: 'pl', params: { n: 1 } }))
    expect(JSON.parse(f.calls.at(-1)!.body!)).toEqual({ pipeline: 'pl', params: { n: 1 } })
    expect(stale(keys.env('p', 'e'))).toBe(true)
    expect(stale(keys.runs({ project: 'p' }))).toBe(true)

    seed(keys.historyLogs('p', 'e', 'r1', { node: 'n' }))
    await act(() => m().stop.mutateAsync({ project: 'p', env: 'e', run: 'r1' }))
    expect(stale(keys.run('p', 'e', 'r1'))).toBe(true)
    // A node's reads are not the run: a stop leaves them.
    expect(stale(keys.historyLogs('p', 'e', 'r1', { node: 'n' }))).toBe(false)

    await act(() => m().create.mutateAsync({ name: 'n', environments: [{ name: 'dev', nodeClass: 'small' }] }))
    expect(JSON.parse(f.calls.at(-1)!.body!)).toEqual({ name: 'n', environments: [{ name: 'dev', nodeClass: 'small' }] })
    expect(stale(keys.projects())).toBe(true)

    await act(() => m().del.mutateAsync({ name: 'n' }))
    await act(() => m().addEnv.mutateAsync({ project: 'p', name: 'stage' }))
    expect(JSON.parse(f.calls.at(-1)!.body!)).toEqual({ name: 'stage' })
    expect(stale(keys.graph('p'))).toBe(true)
    await act(() => m().rmEnv.mutateAsync({ project: 'p', env: 'e' }))

    await act(() => m().put.mutateAsync({ project: 'p', env: 'e', name: 's', data: { k: 'v' } }))
    expect(JSON.parse(f.calls.at(-1)!.body!)).toEqual({ data: { k: 'v' } })
    expect(stale(keys.secrets('p', 'e'))).toBe(true)
    seed(keys.secrets('p', 'e'))
    await act(() => m().delSecret.mutateAsync({ project: 'p', env: 'e', name: 's' }))
    expect(f.calls.at(-1)!.headers.get('Content-Type')).toBeNull()
    expect(stale(keys.secrets('p', 'e'))).toBe(true)

    const pushed = await act(() =>
      m().push.mutateAsync({ project: 'p', env: 'e', queue: 'q', items: [{ key: 'k', data: { a: 1 } }] }),
    )
    expect(pushed.results[0].result).toBe('created')
    expect(JSON.parse(f.calls.at(-1)!.body!)).toEqual({ items: [{ key: 'k', data: { a: 1 } }] })

    await act(() => m().delPipeline.mutateAsync({ project: 'p', env: 'e', name: 'pl' }))
    expect(f.calls.at(-1)!.method).toBe('DELETE')
    expect(stale(keys.pipeline('p', 'e', 'pl'))).toBe(true)

    expect(f.calls.filter((c) => c.url.pathname.startsWith('/api/') && c.method !== 'GET')).toHaveLength(10)
  })
})

describe('useSpans', () => {
  const path = 'GET /api/envs/p/e/runs/u/spans'
  const tick = (ms: number) => act(() => vi.advanceTimersByTimeAsync(ms))

  afterEach(() => {
    vi.useRealTimers()
  })

  function spans(withRun = false) {
    return mockFetch({
      [path]: {
        body: { spans: withRun ? [{ v: 1, traceId: 'T', spanId: 'R', name: 'run', start: '', end: '', status: { code: 'ok' }, from: 'operator' }] : [], truncated: false },
      },
    })
  }

  it('reads the run’s spans', async () => {
    const f = spans()
    const { wrapper } = setup()
    const { result } = renderHook(() => useSpans('p', 'e', 'u', { live: false }), { wrapper })
    await waitFor(() => expect(result.current.data).toEqual({ spans: [], truncated: false }))
    expect(f.callsTo(path)).toHaveLength(1)
    expect(f.calls[0].url.pathname).toBe('/api/envs/p/e/runs/u/spans')
  })

  it('reads them again every 10 s while the run is live', async () => {
    vi.useFakeTimers()
    const f = spans()
    const { wrapper } = setup()
    renderHook(() => useSpans('p', 'e', 'u', { live: true }), { wrapper })
    await tick(0)
    expect(f.callsTo(path)).toHaveLength(1)
    await tick(9_000)
    expect(f.callsTo(path)).toHaveLength(1)
    await tick(1_000)
    expect(f.callsTo(path)).toHaveLength(2)
    await tick(10_000)
    expect(f.callsTo(path)).toHaveLength(3)
  })

  it('after the run ended, reads them every 5 s, at most 6 times', async () => {
    vi.useFakeTimers()
    const f = spans()
    const { wrapper } = setup()
    renderHook(() => useSpans('p', 'e', 'u', { live: false }), { wrapper })
    await tick(0)
    expect(f.callsTo(path)).toHaveLength(1)
    await tick(5_000)
    expect(f.callsTo(path)).toHaveLength(2)
    for (let i = 0; i < 5; i++) await tick(5_000)
    expect(f.callsTo(path)).toHaveLength(7)
    await tick(60_000)
    expect(f.callsTo(path)).toHaveLength(7)
  })

  it('counts the 6 from when a live run ends', async () => {
    vi.useFakeTimers()
    const f = spans()
    const { wrapper } = setup()
    const { rerender } = renderHook(({ live }) => useSpans('p', 'e', 'u', { live }), { wrapper, initialProps: { live: true } })
    await tick(0)
    await tick(10_000)
    expect(f.callsTo(path)).toHaveLength(2)
    rerender({ live: false })
    await tick(30_000)
    expect(f.callsTo(path)).toHaveLength(8)
    await tick(60_000)
    expect(f.callsTo(path)).toHaveLength(8)
  })

  it('counts the 6 per run when the run changes under it', async () => {
    vi.useFakeTimers()
    const f = mockFetch({
      [path]: { body: { spans: [], truncated: false } },
      'GET /api/envs/p/e/runs/b/spans': { body: { spans: [], truncated: false } },
    })
    const { wrapper } = setup()
    const { rerender } = renderHook(({ run, live }) => useSpans('p', 'e', run, { live }), { wrapper, initialProps: { run: 'u', live: true } })
    await tick(0)
    for (let i = 0; i < 20; i++) await tick(10_000)
    rerender({ run: 'u', live: false })
    await tick(60_000)
    expect(f.callsTo(path)).toHaveLength(27)
    rerender({ run: 'b', live: false })
    await tick(0)
    expect(f.callsTo('GET /api/envs/p/e/runs/b/spans')).toHaveLength(1)
    await tick(120_000)
    expect(f.callsTo('GET /api/envs/p/e/runs/b/spans')).toHaveLength(7)
    expect(f.callsTo(path)).toHaveLength(27)
  })

  it('stops once a run span is read', async () => {
    vi.useFakeTimers()
    const g = spans(true)
    const { wrapper } = setup()
    renderHook(() => useSpans('p', 'e', 'u', { live: false }), { wrapper })
    await tick(0)
    await tick(60_000)
    expect(g.callsTo(path)).toHaveLength(1)
  })

  it('says when the reads after the end are spent', async () => {
    vi.useFakeTimers()
    const f = spans()
    const { wrapper } = setup()
    const { result } = renderHook(() => useSpans('p', 'e', 'u', { live: false }), { wrapper })
    await tick(0)
    expect(result.current.spent).toBe(false)
    await tick(25_000)
    expect(result.current.spent).toBe(false)
    // The last read is made at 30 s; its answer lands a moment later.
    await tick(5_000)
    await tick(1_000)
    expect(f.callsTo(path)).toHaveLength(7)
    expect(result.current.spent).toBe(true)
    await tick(60_000)
    expect(f.callsTo(path)).toHaveLength(7)
    expect(result.current.spent).toBe(true)
  })
})
