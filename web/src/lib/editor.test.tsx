import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, render, renderHook, screen } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { ToastProvider } from '../components/ui/toast'
import { SAVE_DEBOUNCE_MS, usePipelineEditor, type PipelineEditor } from './editor'
import { emptyDoc, LAYOUT_KEY, LAYOUT_REMOVE, setLabels, setPositions, writeLayout, type Doc } from './pipelineDoc'
import { keys } from './queries'
import { FakeEventSource, mockFetch, type MockAnswer, type MockRequest } from '../test/server'
import type { BundleWriteResult, EnvView, PipelineGet } from './types'

const GET = 'GET /api/envs/p/dev/pipelines/pl'
const PUT = 'PUT /api/envs/p/dev/bundle/pipeline/pl?wait=10'
const CHANGED = 'This pipeline was changed elsewhere; your version was saved over it.'
const DELETED = 'This pipeline was deleted elsewhere. Saving will create it again.'
const NO_NODES_ELSEWHERE = 'This pipeline was changed elsewhere. Your version has no nodes and is not saved.'
const NOT_SAVED = 'Pipeline "pl" in dev: the last changes were not saved.'

function doc(...ids: string[]): Doc {
  return { ...emptyDoc('pl'), spec: { nodes: ids.map((id) => ({ id, image: 'img' })) } }
}

// objRev is the object revision the mocks give with Bundle revision n.
const objRev = (n: number) => n.toString(16).padStart(16, '0')

function got(d: Doc, revision = 1): PipelineGet {
  return { object: d, valid: true, message: '', revision, appliedRevision: revision, objectRevision: objRev(revision) }
}

function ok(revision: number, more: Partial<BundleWriteResult> = {}): MockAnswer {
  return { body: { revision, applied: true, message: '', valid: true, validMessage: '', objectRevision: objRev(revision), ...more } }
}

function view(revision: number): EnvView {
  return { namespace: 'p-dev', phase: 'Ready', bundle: { revision, appliedRevision: revision, objects: [], conditions: [] }, pipelines: [], queues: [], runs: [] }
}

// Puts answers PUTs in order from answers (the last one repeating), or,
// when an answer is 'hold', keeps it until release() is called.
function puts(...answers: (MockAnswer | 'hold' | (() => never))[]) {
  const bodies: Doc[] = []
  let release: (a: MockAnswer) => void = () => {}
  let i = 0
  const route = (req: MockRequest): MockAnswer | Promise<MockAnswer> => {
    bodies.push(JSON.parse(req.body ?? 'null') as Doc)
    const a = answers[Math.min(i++, answers.length - 1)]
    if (a === 'hold') return new Promise<MockAnswer>((r) => (release = r))
    if (typeof a === 'function') return a()
    return a
  }
  return { route, bodies, release: (a: MockAnswer) => release(a) }
}

function setup(opts?: { create?: boolean }, strict = false) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } })
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}>
      <ToastProvider>{children}</ToastProvider>
    </QueryClientProvider>
  )
  // reactStrictMode, not a <StrictMode> in the wrapper: only StrictMode at
  // the root runs effects twice (mount, unmount, mount) under React 19.
  const r = renderHook((t: Target) => usePipelineEditor(t.project, t.env, t.name, opts), {
    wrapper,
    initialProps: { project: 'p', env: 'dev', name: 'pl' },
    reactStrictMode: strict,
  })
  return { client, ...r }
}

// setupLeaving renders the editor under providers that stay when the
// editor leaves (as the app's do), so that its toasts can be seen.
function setupLeaving(opts?: { create?: boolean }) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } })
  const ref: { current?: PipelineEditor } = {}
  function Probe() {
    ref.current = usePipelineEditor('p', 'dev', 'pl', opts)
    return null
  }
  const tree = (open: boolean) => (
    <QueryClientProvider client={client}>
      <ToastProvider>{open && <Probe />}</ToastProvider>
    </QueryClientProvider>
  )
  const r = render(tree(true))
  return { result: ref as { current: PipelineEditor }, leave: () => r.rerender(tree(false)) }
}

interface Target {
  project: string
  env: string
  name: string
}

// tick advances fake time by ms, letting promises settle between timers.
const tick = (ms: number) => act(() => vi.advanceTimersByTimeAsync(ms))

function env(revision: number) {
  act(() => FakeEventSource.latest().emit('env', { project: 'p', env: 'dev', view: view(revision) }))
}

beforeEach(() => {
  vi.useFakeTimers()
  FakeEventSource.install()
})

afterEach(() => {
  cleanup()
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('usePipelineEditor', () => {
  it('saves once, 800 ms after the last of three quick changes', async () => {
    const p = puts('hold')
    const f = mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    expect(result.current.status).toBe('ready')
    expect(result.current.doc).toEqual(doc('a'))
    expect(result.current.save).toEqual({ kind: 'idle' })

    act(() => result.current.change(doc('a', 'b')))
    expect(result.current.save).toEqual({ kind: 'pending' })
    expect(result.current.dirty).toBe(true)
    await tick(300)
    act(() => result.current.change(doc('a', 'b', 'c')))
    await tick(300)
    act(() => result.current.change((d) => ({ ...d, spec: { nodes: [...d.spec.nodes, { id: 'd', image: 'img' }] } })))
    await tick(SAVE_DEBOUNCE_MS - 1)
    expect(f.callsTo(PUT)).toHaveLength(0)
    expect(result.current.save).toEqual({ kind: 'pending' })
    await tick(1)
    expect(f.callsTo(PUT)).toHaveLength(1)
    expect(p.bodies[0]).toEqual(doc('a', 'b', 'c', 'd'))
    expect(result.current.save).toEqual({ kind: 'saving' })
    expect(result.current.dirty).toBe(true)

    p.release(ok(2))
    await tick(0)
    expect(result.current.save).toEqual({ kind: 'applied', revision: 2 })
    expect(result.current.dirty).toBe(false)
    expect(f.callsTo(PUT)).toHaveLength(1)
  })

  it('keeps one save in flight and then sends only the newest document', async () => {
    const p = puts('hold', ok(3))
    const f = mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(f.callsTo(PUT)).toHaveLength(1)

    act(() => result.current.change(doc('a', 'b', 'c')))
    act(() => result.current.change(doc('a', 'b', 'c', 'd')))
    act(() => result.current.change(doc('a', 'b', 'c', 'd', 'e')))
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(PUT)).toHaveLength(1)
    expect(result.current.save).toEqual({ kind: 'saving' })

    p.release(ok(2))
    await tick(0)
    expect(f.callsTo(PUT)).toHaveLength(2)
    expect(p.bodies[1]).toEqual(doc('a', 'b', 'c', 'd', 'e'))
    expect(result.current.save).toEqual({ kind: 'applied', revision: 3 })
    expect(result.current.dirty).toBe(false)
  })

  it('sends an undo made while a save is in flight once that save answers', async () => {
    const p = puts('hold', ok(3))
    const f = mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(f.callsTo(PUT)).toHaveLength(1)
    // Back to the stored document while the save of the change is out.
    act(() => result.current.undo())
    expect(result.current.doc).toEqual(doc('a'))
    p.release(ok(2))
    await tick(0)
    expect(f.callsTo(PUT)).toHaveLength(2)
    expect(p.bodies[1]).toEqual(doc('a'))
    expect(result.current.save).toEqual({ kind: 'applied', revision: 3 })
    expect(result.current.dirty).toBe(false)
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(PUT)).toHaveLength(2)
  })

  it('sends a value toggled back while its save is in flight once that save answers', async () => {
    const p = puts('hold', ok(3))
    const f = mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change((d) => setLabels(d, { on: 'yes' })))
    await tick(SAVE_DEBOUNCE_MS)
    act(() => result.current.change((d) => setLabels(d, {})))
    p.release(ok(2))
    await tick(0)
    expect(f.callsTo(PUT)).toHaveLength(2)
    expect(p.bodies[1]).toEqual(doc('a'))
    expect(result.current.dirty).toBe(false)
    expect(result.current.save).toEqual({ kind: 'applied', revision: 3 })
  })

  it('sends nothing more when nothing changed while the save was in flight', async () => {
    const p = puts('hold', ok(3))
    const f = mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    p.release(ok(2))
    await tick(SAVE_DEBOUNCE_MS * 3)
    expect(f.callsTo(PUT)).toHaveLength(1)
    expect(result.current.save).toEqual({ kind: 'applied', revision: 2 })
  })

  it('does not send again and again after an error answer', async () => {
    const p = puts('hold', { status: 500, body: { error: 'apiserver down' } })
    const f = mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    act(() => result.current.undo())
    act(() => result.current.redo())
    act(() => result.current.change(doc('a', 'b', 'c')))
    act(() => result.current.retry())
    p.release({ status: 500, body: { error: 'apiserver down' } })
    await tick(SAVE_DEBOUNCE_MS * 5)
    // The held save, then the newest document once; no loop on errors.
    expect(f.callsTo(PUT)).toHaveLength(2)
    expect(result.current.save).toEqual({ kind: 'error', message: 'apiserver down' })
    expect(result.current.dirty).toBe(true)
  })

  it('reports an invalid pipeline and the node its message names', async () => {
    const message = 'node "b": no such rill'
    mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: ok(2, { valid: false, validMessage: message }) })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(result.current.save).toEqual({ kind: 'invalid', message, node: 'b' })
    expect(result.current.dirty).toBe(false)
  })

  it('treats applied with no verdict yet as applied, and not applied as an error', async () => {
    const p = puts(ok(2, { valid: null }), { body: { revision: 3, applied: false, message: 'apply failed: denied', valid: null, validMessage: '' } })
    mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(result.current.save).toEqual({ kind: 'applied', revision: 2 })
    act(() => result.current.change(doc('a', 'b', 'c')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(result.current.save).toEqual({ kind: 'error', message: 'apply failed: denied' })
    expect(result.current.dirty).toBe(true)
  })

  it.each([
    ['a timeout', { status: 504, body: { revision: 2, message: 'the applier did not report within 10s', error: 'the applier did not report within 10s' } }, 'the applier did not report within 10s'],
    ['a conflict', { status: 409, body: { error: 'the Bundle changed; try again' } }, 'the Bundle changed; try again'],
    [
      'a failed fetch',
      () => {
        throw new TypeError('Failed to fetch')
      },
      'the console cannot be reached: Failed to fetch',
    ],
  ] as const)('keeps the document dirty after %s and sends it on retry and on the next change', async (_, failure, message) => {
    const p = puts(failure as MockAnswer, ok(5), ok(6))
    const f = mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(result.current.save).toEqual({ kind: 'error', message })
    expect(result.current.dirty).toBe(true)
    expect(result.current.doc).toEqual(doc('a', 'b'))

    act(() => result.current.retry())
    await tick(0)
    expect(f.callsTo(PUT)).toHaveLength(2)
    expect(p.bodies[1]).toEqual(doc('a', 'b'))
    expect(result.current.save).toEqual({ kind: 'applied', revision: 5 })

    act(() => result.current.change(doc('a', 'b', 'c')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(p.bodies[2]).toEqual(doc('a', 'b', 'c'))
  })

  it('sends the document on the next change after an error', async () => {
    const p = puts({ status: 409, body: { error: 'conflict' } }, ok(4))
    mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(result.current.save.kind).toBe('error')
    act(() => result.current.change(doc('a', 'b', 'c')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(p.bodies).toEqual([doc('a', 'b'), doc('a', 'b', 'c')])
    expect(result.current.dirty).toBe(false)
  })

  it('remembers the revision a timed-out save got as its own', async () => {
    const p = puts({ status: 504, body: { revision: 7, message: 'late', error: 'late' } })
    const f = mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    env(7)
    await tick(0)
    expect(f.callsTo(GET)).toHaveLength(1)
    expect(screen.queryByText(CHANGED)).toBeNull()
  })

  it('merges a burst of changes into one undo step; undo saves, redo reapplies', async () => {
    const p = puts(ok(2))
    const f = mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    const at = (x: number) => setPositions(doc('a'), { a: { x, y: 0 } })
    for (const x of [10, 20, 30]) {
      act(() => result.current.change(at(x), { history: 'merge' }))
      await tick(100)
    }
    expect(result.current.canUndo).toBe(true)
    await tick(SAVE_DEBOUNCE_MS)
    expect(f.callsTo(PUT)).toHaveLength(1)

    act(() => result.current.undo())
    expect(result.current.doc).toEqual(doc('a'))
    expect(result.current.canUndo).toBe(false)
    expect(result.current.canRedo).toBe(true)
    expect(result.current.save).toEqual({ kind: 'pending' })
    await tick(SAVE_DEBOUNCE_MS)
    expect(f.callsTo(PUT)).toHaveLength(2)
    expect(p.bodies[1].metadata.annotations).toEqual({ [LAYOUT_KEY]: LAYOUT_REMOVE })

    act(() => result.current.redo())
    expect(result.current.doc).toEqual(at(30))
    await tick(SAVE_DEBOUNCE_MS)
    expect(p.bodies[2]).toEqual(at(30))
  })

  it('starts a new undo step for a merge after a pause, and pushes and skips as asked', async () => {
    mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: ok(2) })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b'), { history: 'merge' }))
    await tick(SAVE_DEBOUNCE_MS + 1)
    act(() => result.current.change(doc('a', 'b', 'c'), { history: 'merge' }))
    act(() => result.current.change(doc('a', 'b', 'c', 'd'), { history: 'skip' }))
    act(() => result.current.change(doc('a', 'b', 'c', 'd', 'e')))
    act(() => result.current.undo())
    expect(result.current.doc).toEqual(doc('a', 'b', 'c', 'd'))
    act(() => result.current.undo())
    expect(result.current.doc).toEqual(doc('a', 'b'))
    act(() => result.current.undo())
    expect(result.current.doc).toEqual(doc('a'))
  })

  it('reloads a clean pipeline changed elsewhere and clears the undo stack', async () => {
    let served = got(doc('a'), 1)
    const p = puts(ok(2))
    const f = mockFetch({ [GET]: () => ({ body: served }), [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(result.current.canUndo).toBe(true)

    served = got(doc('x'), 4)
    env(4)
    await tick(0)
    expect(f.callsTo(GET)).toHaveLength(2)
    expect(result.current.doc).toEqual(doc('x'))
    expect(result.current.canUndo).toBe(false)
    expect(result.current.dirty).toBe(false)
    expect(screen.queryByText(CHANGED)).toBeNull()
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(PUT)).toHaveLength(1)
  })

  it('keeps unsaved edits over a change made elsewhere, saves them and says so once', async () => {
    let served = got(doc('a'), 1)
    const p = puts(ok(6))
    const f = mockFetch({ [GET]: () => ({ body: served }), [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    served = got(doc('x'), 5)
    env(4)
    env(4)
    env(5)
    await tick(0)
    // One read for the three revisions: the revisions heard during it are
    // no newer than the one it read.
    expect(f.callsTo(GET)).toHaveLength(2)
    expect(screen.getAllByText(CHANGED)).toHaveLength(1)
    expect(result.current.doc).toEqual(doc('a', 'b'))
    expect(result.current.dirty).toBe(true)
    await tick(SAVE_DEBOUNCE_MS)
    expect(p.bodies).toEqual([doc('a', 'b')])
    expect(result.current.doc).toEqual(doc('a', 'b'))
    expect(screen.getAllByText(CHANGED)).toHaveLength(1)
  })

  it('reads the pipeline on a revision of another object while dirty, says nothing and keeps the edits', async () => {
    let served = got(doc('a'), 1)
    const p = puts(ok(6))
    const f = mockFetch({ [GET]: () => ({ body: served }), [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    // A queue was written: the Bundle revision moved, the pipeline did not.
    served = got(doc('a'), 4)
    env(4)
    await tick(0)
    expect(f.callsTo(GET)).toHaveLength(2)
    expect(screen.queryByText(CHANGED)).toBeNull()
    expect(result.current.doc).toEqual(doc('a', 'b'))
    await tick(SAVE_DEBOUNCE_MS)
    expect(p.bodies).toEqual([doc('a', 'b')])
    expect(result.current.dirty).toBe(false)
  })

  it('takes its own save whose answer was lost, found stored, as saved: no toast, clean', async () => {
    let served = got(doc('a'), 1)
    const p = puts(() => {
      throw new TypeError('Failed to fetch')
    })
    const f = mockFetch({ [GET]: () => ({ body: served }), [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(result.current.save.kind).toBe('error')
    // The write landed all the same.
    served = got(doc('a', 'b'), 2)
    env(2)
    await tick(0)
    expect(f.callsTo(GET)).toHaveLength(2)
    expect(screen.queryByText(CHANGED)).toBeNull()
    expect(result.current.dirty).toBe(false)
    expect(result.current.doc).toEqual(doc('a', 'b'))
    expect(result.current.save.kind).not.toBe('error')
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(PUT)).toHaveLength(1)
  })

  it('takes a lost-answer save found stored as saved while newer edits wait, and saves those', async () => {
    let served = got(doc('a'), 1)
    const p = puts(() => {
      throw new TypeError('Failed to fetch')
    }, ok(3))
    const f = mockFetch({ [GET]: () => ({ body: served }), [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    act(() => result.current.change(doc('a', 'b', 'c')))
    served = got(doc('a', 'b'), 2)
    env(2)
    await tick(0)
    expect(f.callsTo(GET)).toHaveLength(2)
    expect(screen.queryByText(CHANGED)).toBeNull()
    expect(result.current.doc).toEqual(doc('a', 'b', 'c'))
    await tick(SAVE_DEBOUNCE_MS)
    expect(p.bodies).toEqual([doc('a', 'b'), doc('a', 'b', 'c')])
    expect(result.current.dirty).toBe(false)
    expect(screen.queryByText(CHANGED)).toBeNull()
  })

  it('says a pipeline deleted elsewhere while dirty will be made again by the save, keeping the edits', async () => {
    let served: MockAnswer = { body: got(doc('a'), 1) }
    const p = puts(ok(6))
    const f = mockFetch({ [GET]: () => served, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    served = { status: 404, body: { error: 'no pipeline pl' } }
    env(4)
    await tick(0)
    expect(f.callsTo(GET)).toHaveLength(2)
    expect(screen.getAllByText(DELETED)).toHaveLength(1)
    expect(screen.queryByText(CHANGED)).toBeNull()
    expect(result.current.status).toBe('ready')
    expect(result.current.doc).toEqual(doc('a', 'b'))
    expect(result.current.exists).toBe(false)
    await tick(SAVE_DEBOUNCE_MS)
    expect(p.bodies).toEqual([doc('a', 'b')])
  })

  it('changes nothing when the read after a revision fails while dirty', async () => {
    let served: MockAnswer = { body: got(doc('a'), 1) }
    const f = mockFetch({ [GET]: () => served, [PUT]: ok(6) })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    served = { status: 500, body: { error: 'boom' } }
    env(4)
    await tick(0)
    expect(f.callsTo(GET)).toHaveLength(2)
    expect(screen.queryByText(CHANGED)).toBeNull()
    expect(result.current.status).toBe('ready')
    expect(result.current.doc).toEqual(doc('a', 'b'))
    expect(result.current.dirty).toBe(true)
  })

  // reads answers GETs from answers in order (the last one repeating); a
  // 'hold' answer waits for release().
  function reads(...answers: (MockAnswer | 'hold')[]) {
    let release: (a: MockAnswer) => void = () => {}
    let i = 0
    const route = (): MockAnswer | Promise<MockAnswer> => {
      const a = answers[Math.min(i++, answers.length - 1)]
      if (a === 'hold') return new Promise<MockAnswer>((r) => (release = r))
      return a
    }
    return { route, release: (a: MockAnswer) => release(a) }
  }

  it.each([
    ['its own older document', { body: got(doc('a'), 2) }],
    ['someone else’s older document', { body: got(doc('c'), 2) }],
  ] as const)('never adopts a read that started before its save was acknowledged: %s', async (_, stale) => {
    const g = reads({ body: got(doc('a'), 1) }, 'hold')
    const p = puts(ok(3))
    const f = mockFetch({ [GET]: g.route, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    env(2)
    expect(f.callsTo(GET)).toHaveLength(2)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(p.bodies).toEqual([doc('a', 'b')])
    expect(result.current.dirty).toBe(false)
    g.release(stale as MockAnswer)
    await tick(0)
    expect(result.current.doc).toEqual(doc('a', 'b'))
    expect(result.current.dirty).toBe(false)
    expect(result.current.status).toBe('ready')
    expect(result.current.save).toEqual({ kind: 'applied', revision: 3 })
    expect(screen.queryByText(CHANGED)).toBeNull()
    // Older than its own save: dropped, not read again.
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(GET)).toHaveLength(2)
    expect(f.callsTo(PUT)).toHaveLength(1)
  })

  it('does not take a 404 of a read that started before its save for a deletion: it reads again', async () => {
    const g = reads({ body: got(doc('a'), 1) }, 'hold', { body: got(doc('a', 'b'), 3) })
    const p = puts(ok(3))
    const f = mockFetch({ [GET]: g.route, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    env(2)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    g.release({ status: 404, body: { error: 'no pipeline pl' } })
    await tick(0)
    expect(f.callsTo(GET)).toHaveLength(3)
    expect(result.current.status).toBe('ready')
    expect(result.current.doc).toEqual(doc('a', 'b'))
    expect(result.current.dirty).toBe(false)
    expect(screen.queryByText(DELETED)).toBeNull()
  })

  it('reads once more when a read answers after a local edit, and judges against the present', async () => {
    const g = reads({ body: got(doc('a'), 1) }, 'hold', { body: got(doc('x'), 2) })
    const f = mockFetch({ [GET]: g.route, [PUT]: ok(6) })
    const { result } = setup()
    await tick(0)
    env(2)
    act(() => result.current.change(doc('a', 'b')))
    g.release({ body: got(doc('x'), 2) })
    await tick(0)
    expect(f.callsTo(GET)).toHaveLength(3)
    expect(result.current.doc).toEqual(doc('a', 'b'))
    expect(result.current.dirty).toBe(true)
    expect(screen.getAllByText(CHANGED)).toHaveLength(1)
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(GET)).toHaveLength(3)
  })

  it('creating: a revision of another object before the first save lands says nothing of a deletion', async () => {
    const p = puts('hold')
    mockFetch({ [GET]: { status: 404, body: { error: 'no pipeline pl' } }, [PUT]: p.route })
    const { result } = setup({ create: true })
    await tick(0)
    env(5)
    act(() => result.current.change(doc('a')))
    env(6)
    await tick(0)
    expect(screen.queryByText(DELETED)).toBeNull()
    expect(result.current.doc).toEqual(doc('a'))
    expect(result.current.status).toBe('ready')
  })

  it.each([
    ['clean, a 404', false, { status: 404, body: { error: 'no pipeline pl' } }],
    ['dirty, another document', true, { body: got(doc('x'), 5) }],
  ] as const)('ignores a read answering while discarded (%s)', async (_, dirty, answer) => {
    const g = reads({ body: got(doc('a'), 1) }, 'hold')
    mockFetch({ [GET]: g.route, [PUT]: ok(6) })
    const { result } = setup()
    await tick(0)
    if (dirty) act(() => result.current.change(doc('a', 'b')))
    env(5)
    let discarded!: Promise<void>
    act(() => {
      discarded = result.current.discard()
    })
    await act(() => discarded)
    g.release(answer as MockAnswer)
    await tick(0)
    expect(result.current.status).toBe('ready')
    expect(result.current.doc).toEqual(dirty ? doc('a', 'b') : doc('a'))
    expect(screen.queryByText(CHANGED)).toBeNull()
    expect(screen.queryByText(DELETED)).toBeNull()
  })

  it('keeps a not-applied result when a read finds the stored pipeline equal to the local one', async () => {
    let served = got(doc('a'), 1)
    const p = puts({ body: { revision: 2, applied: false, message: 'apply failed: denied', valid: null, validMessage: '' } })
    mockFetch({ [GET]: () => ({ body: served }), [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(result.current.save).toEqual({ kind: 'error', message: 'apply failed: denied' })
    served = got(doc('a', 'b'), 3)
    env(3)
    await tick(0)
    expect(result.current.dirty).toBe(false)
    expect(result.current.save).toEqual({ kind: 'error', message: 'apply failed: denied' })
  })

  it('says a change elsewhere to a document without nodes is not saved', async () => {
    let served = got(doc('a'), 1)
    mockFetch({ [GET]: () => ({ body: served }), [PUT]: ok(6) })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc()))
    served = got(doc('x'), 4)
    env(4)
    await tick(0)
    expect(screen.getAllByText(NO_NODES_ELSEWHERE)).toHaveLength(1)
    expect(screen.queryByText(CHANGED)).toBeNull()
    expect(result.current.doc).toEqual(doc())
  })

  it('does not take its own save for a change elsewhere, before or after the answer', async () => {
    const p = puts('hold', ok(3))
    const f = mockFetch({ [GET]: { body: got(doc('a'), 1) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    env(2) // the save's own revision, heard before its answer
    p.release(ok(2))
    await tick(0)
    env(2)
    act(() => result.current.change(doc('a', 'b', 'c')))
    await tick(SAVE_DEBOUNCE_MS)
    env(3)
    await tick(0)
    expect(f.callsTo(GET)).toHaveLength(1)
    expect(screen.queryByText(CHANGED)).toBeNull()
    expect(result.current.save).toEqual({ kind: 'applied', revision: 3 })
  })

  it('reloads after its save when a newer revision was heard while it was in flight', async () => {
    let served = got(doc('a'), 1)
    const p = puts('hold')
    const f = mockFetch({ [GET]: () => ({ body: served }), [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    env(3)
    expect(f.callsTo(GET)).toHaveLength(1)
    served = got(doc('z'), 3)
    p.release(ok(2))
    await tick(0)
    expect(f.callsTo(GET)).toHaveLength(2)
    expect(result.current.doc).toEqual(doc('z'))
  })

  it('creates: reads first; a 404 gives an empty document, nothing sent until the first change', async () => {
    const p = puts(ok(1))
    const f = mockFetch({ [GET]: { status: 404, body: { error: 'no pipeline pl' } }, [PUT]: p.route })
    const { result } = setup({ create: true })
    expect(result.current.status).toBe('loading')
    await tick(0)
    expect(f.callsTo(GET)).toHaveLength(1)
    expect(result.current.status).toBe('ready')
    expect(result.current.existed).toBe(false)
    expect(result.current.doc).toEqual(emptyDoc('pl'))
    expect(result.current.dirty).toBe(false)
    await tick(SAVE_DEBOUNCE_MS * 3)
    expect(f.callsTo(PUT)).toHaveLength(0)
    act(() => result.current.change(doc('a')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(p.bodies).toEqual([doc('a')])
    expect(result.current.existed).toBe(false)
  })

  it('creates over a pipeline that exists: opens it as stored, says so, sends nothing', async () => {
    const f = mockFetch({ [GET]: { body: got(doc('a', 'b'), 4) }, [PUT]: ok(5) })
    const { result } = setup({ create: true })
    await tick(0)
    expect(result.current.status).toBe('ready')
    expect(result.current.existed).toBe(true)
    expect(result.current.doc).toEqual(doc('a', 'b'))
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(PUT)).toHaveLength(0)
  })

  it('sends no document without nodes: empty state, no save, flush or unmount', async () => {
    const p = puts(ok(1))
    const f = mockFetch({ [GET]: { status: 404, body: { error: 'no pipeline pl' } }, [PUT]: p.route })
    const { result, unmount } = setup({ create: true })
    await tick(0)
    act(() => result.current.change(setLabels(emptyDoc('pl'), { team: 'x' })))
    expect(result.current.save).toEqual({ kind: 'empty' })
    expect(result.current.dirty).toBe(true)
    await tick(SAVE_DEBOUNCE_MS * 2)
    // Nothing can be saved: flush says the document is not acknowledged.
    let saved: boolean | undefined
    await act(async () => {
      saved = await result.current.flush()
    })
    expect(saved).toBe(false)
    expect(f.callsTo(PUT)).toHaveLength(0)

    act(() => result.current.change((d) => ({ ...d, spec: { nodes: [{ id: 'a', image: 'img' }] } })))
    expect(result.current.save).toEqual({ kind: 'pending' })
    act(() => result.current.change((d) => ({ ...d, spec: { nodes: [] } })))
    expect(result.current.save).toEqual({ kind: 'empty' })
    unmount()
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(PUT)).toHaveLength(0)
  })

  it('saves once a node exists after a pipeline lost all its nodes', async () => {
    const p = puts(ok(2))
    mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc()))
    expect(result.current.save).toEqual({ kind: 'empty' })
    await tick(SAVE_DEBOUNCE_MS)
    expect(p.bodies).toHaveLength(0)
    act(() => result.current.change(doc('b')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(p.bodies).toEqual([doc('b')])
  })

  it('says missing when the pipeline does not exist', async () => {
    mockFetch({ [GET]: { status: 404, body: { error: 'no pipeline pl' } } })
    const { result } = setup()
    expect(result.current.status).toBe('loading')
    await tick(0)
    expect(result.current.status).toBe('missing')
    expect(result.current.doc).toBeUndefined()
  })

  it('says error with the error when the read fails', async () => {
    mockFetch({ [GET]: { status: 500, body: { error: 'boom' } } })
    const { result } = setup()
    await tick(0)
    expect(result.current.status).toBe('error')
    expect((result.current.error as Error).message).toBe('boom')
  })

  it('shows the stored verdict of an invalid pipeline on load', async () => {
    mockFetch({ [GET]: { body: { ...got(doc('a')), valid: false, message: 'node "a": bad config' } } })
    const { result } = setup()
    await tick(0)
    expect(result.current.save).toEqual({ kind: 'invalid', message: 'node "a": bad config', node: 'a' })
  })

  it('sends a pending document at once on unmount', async () => {
    const p = puts(ok(2))
    const f = mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result, unmount } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    unmount()
    await tick(0)
    expect(p.bodies).toEqual([doc('a', 'b')])
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(PUT)).toHaveLength(1)
  })

  it('flush saves at once and resolves after the answer', async () => {
    const p = puts('hold')
    mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    let done = false
    let flushed!: Promise<void>
    act(() => {
      flushed = result.current.flush().then(() => {
        done = true
      })
    })
    await tick(0)
    expect(p.bodies).toEqual([doc('a', 'b')])
    expect(done).toBe(false)
    p.release(ok(2))
    await act(() => flushed)
    expect(done).toBe(true)
    expect(result.current.dirty).toBe(false)
  })

  it('flush resolves true once the document is acknowledged, and true when nothing is to save', async () => {
    mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: ok(2) })
    const { result } = setup()
    await tick(0)
    let saved: boolean | undefined
    await act(async () => {
      saved = await result.current.flush()
    })
    expect(saved).toBe(true)
    act(() => result.current.change(doc('a', 'b')))
    await act(async () => {
      saved = await result.current.flush()
    })
    expect(saved).toBe(true)
    expect(result.current.dirty).toBe(false)
  })

  it('flush resolves false when the save fails, keeping the document', async () => {
    mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: { status: 500, body: { error: 'apiserver down' } } })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    let saved: boolean | undefined
    await act(async () => {
      saved = await result.current.flush()
    })
    expect(saved).toBe(false)
    expect(result.current.save).toEqual({ kind: 'error', message: 'apiserver down' })
    expect(result.current.doc).toEqual(doc('a', 'b'))
  })

  it('after discard sends nothing: not by the debounce, flush or unmount', async () => {
    const f = mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: ok(2) })
    const { result, unmount } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await act(() => result.current.discard())
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(PUT)).toHaveLength(0)
    act(() => result.current.change(doc('a', 'b', 'c')))
    await tick(SAVE_DEBOUNCE_MS * 2)
    let saved: boolean | undefined
    await act(async () => {
      saved = await result.current.flush()
    })
    expect(saved).toBe(false)
    act(() => result.current.retry())
    unmount()
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(PUT)).toHaveLength(0)
  })

  it('discard waits for the save in flight and drops the newer document queued behind it', async () => {
    const p = puts('hold', ok(3))
    const f = mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result, unmount } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(f.callsTo(PUT)).toHaveLength(1)
    act(() => result.current.change(doc('a', 'b', 'c')))
    act(() => result.current.retry())
    let done = false
    let discarded!: Promise<void>
    act(() => {
      discarded = result.current.discard().then(() => {
        done = true
      })
    })
    await tick(0)
    expect(done).toBe(false)
    p.release(ok(2))
    await act(() => discarded)
    expect(done).toBe(true)
    unmount()
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(PUT)).toHaveLength(1)
  })

  it('resume saves again, starting with the edits made before the discard', async () => {
    const p = puts(ok(2), ok(3))
    const f = mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await act(() => result.current.discard())
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(PUT)).toHaveLength(0)
    act(() => result.current.resume())
    await tick(SAVE_DEBOUNCE_MS)
    expect(p.bodies).toEqual([doc('a', 'b')])
    act(() => result.current.change(doc('a', 'b', 'c')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(p.bodies).toEqual([doc('a', 'b'), doc('a', 'b', 'c')])
  })

  it('a discarded editor reads nothing again on a change elsewhere', async () => {
    const f = mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: ok(2) })
    const { result } = setup()
    await tick(0)
    await act(() => result.current.discard())
    env(5)
    await tick(SAVE_DEBOUNCE_MS)
    expect(f.callsTo(GET)).toHaveLength(1)
  })

  it('checks on resume a change elsewhere heard while discarded', async () => {
    let served = got(doc('a'), 1)
    const f = mockFetch({ [GET]: () => ({ body: served }), [PUT]: ok(2) })
    const { result } = setup()
    await tick(0)
    await act(() => result.current.discard())
    served = got(doc('x'), 5)
    env(5)
    await tick(0)
    expect(f.callsTo(GET)).toHaveLength(1)
    act(() => result.current.resume())
    await tick(0)
    expect(f.callsTo(GET)).toHaveLength(2)
    expect(result.current.doc).toEqual(doc('x'))
  })

  it('a left editor of a stored pipeline whose document has no nodes says once it was not saved', async () => {
    const f = mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: ok(2) })
    const { result, leave } = setupLeaving()
    await tick(0)
    act(() => result.current.change(doc()))
    act(() => leave())
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(PUT)).toHaveLength(0)
    expect(screen.getAllByText(NOT_SAVED)).toHaveLength(1)
  })

  it('a left editor shows no not-saved toast when the person chose to leave the changes', async () => {
    mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: ok(2) })
    const { result, leave } = setupLeaving()
    await tick(0)
    act(() => result.current.change(doc()))
    act(() => result.current.forgetUnsaved())
    act(() => leave())
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(screen.queryByText(NOT_SAVED)).toBeNull()
  })

  it('a left editor of a pipeline not yet stored says nothing of a document without nodes', async () => {
    mockFetch({ [GET]: { status: 404, body: { error: 'no pipeline pl' } }, [PUT]: ok(1) })
    const { result, leave } = setupLeaving({ create: true })
    await tick(0)
    act(() => result.current.change(setLabels(emptyDoc('pl'), { team: 'x' })))
    act(() => leave())
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(screen.queryByText(NOT_SAVED)).toBeNull()
  })

  it('a left editor whose final save fails shows one toast', async () => {
    const p = puts({ status: 500, body: { error: 'apiserver down' } })
    const f = mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: p.route })
    const { result, leave } = setupLeaving()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    act(() => leave())
    await tick(0)
    expect(f.callsTo(PUT)).toHaveLength(1)
    expect(screen.getAllByText(NOT_SAVED)).toHaveLength(1)
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(PUT)).toHaveLength(1)
    expect(screen.getAllByText(NOT_SAVED)).toHaveLength(1)
  })

  it('a left editor whose final save is applied shows no toast', async () => {
    mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: ok(2) })
    const { result, leave } = setupLeaving()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    act(() => leave())
    await tick(0)
    expect(screen.queryByText(/the last changes were not saved/)).toBeNull()
  })

  it('stays live after the StrictMode remount: sends nothing until a change, saves it once, hears a change elsewhere', async () => {
    // StrictMode mounts, unmounts and mounts again: the editor the second
    // mount gets must still tell React of its state and save its changes.
    let served = got(doc('a'))
    const p = puts(ok(2))
    const f = mockFetch({ [GET]: () => ({ body: served }), [PUT]: p.route })
    const { result, unmount } = setup(undefined, true)
    await tick(0)
    expect(result.current.status).toBe('ready')
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(PUT)).toHaveLength(0)
    act(() => result.current.change(doc('a', 'b')))
    expect(result.current.save).toEqual({ kind: 'pending' })
    await tick(SAVE_DEBOUNCE_MS)
    expect(p.bodies).toEqual([doc('a', 'b')])
    expect(result.current.save).toEqual({ kind: 'applied', revision: 2 })
    expect(result.current.dirty).toBe(false)
    // A change elsewhere is still heard, and read.
    served = got(doc('x'), 5)
    env(5)
    await tick(0)
    expect(f.callsTo(GET)).toHaveLength(2)
    expect(result.current.doc).toEqual(doc('x'))
    unmount()
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(PUT)).toHaveLength(1)
  })

  it('asks before the tab closes while dirty', async () => {
    mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: ok(2) })
    const add = vi.spyOn(window, 'addEventListener')
    const remove = vi.spyOn(window, 'removeEventListener')
    const { result } = setup()
    await tick(0)
    const leave = () => {
      const e = new Event('beforeunload', { cancelable: true })
      window.dispatchEvent(e)
      return e.defaultPrevented
    }
    expect(leave()).toBe(false)
    act(() => result.current.change(doc('a', 'b')))
    expect(add).toHaveBeenCalledWith('beforeunload', expect.any(Function))
    expect(leave()).toBe(true)
    await tick(SAVE_DEBOUNCE_MS)
    expect(result.current.dirty).toBe(false)
    expect(remove).toHaveBeenCalledWith('beforeunload', expect.any(Function))
    expect(leave()).toBe(false)
  })

  it('sends the object without status and with only name, labels and annotations in metadata', async () => {
    const stored = {
      ...setLabels(doc('a'), { team: 'x' }),
      metadata: { name: 'pl', namespace: 'p-dev', resourceVersion: '9', labels: { team: 'x' }, annotations: { note: 'n' } },
      status: { conditions: [] },
    } as unknown as Doc
    const p = puts(ok(2))
    mockFetch({ [GET]: { body: got(stored) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change((d) => ({ ...d, spec: { nodes: [...d.spec.nodes, { id: 'b', image: 'img' }] } })))
    await tick(SAVE_DEBOUNCE_MS)
    const body = p.bodies[0] as unknown as Record<string, unknown>
    expect(body).not.toHaveProperty('status')
    expect(body.metadata).toEqual({ name: 'pl', labels: { team: 'x' }, annotations: { note: 'n' } })
    expect(body.apiVersion).toBe('runnel.stream/v1alpha1')
    expect(body.kind).toBe('Pipeline')
  })

  it('sends the layout removal when the stored layout goes, and keeps the local document without it', async () => {
    const withLayout = setPositions(doc('a'), { a: { x: 1, y: 2 } })
    const p = puts(ok(2), ok(3))
    mockFetch({ [GET]: { body: got(withLayout) }, [PUT]: p.route })
    const r = setup()
    await tick(0)
    act(() => r.result.current.change((d) => writeLayout(d, {})))
    await tick(SAVE_DEBOUNCE_MS)
    expect(p.bodies[0].metadata.annotations).toEqual({ [LAYOUT_KEY]: LAYOUT_REMOVE })
    expect(r.result.current.doc?.metadata.annotations).toBeUndefined()
    expect(r.client.getQueryData<PipelineGet>(keys.pipeline('p', 'dev', 'pl'))?.object).toEqual(doc('a'))

    // The removal was acknowledged: the next save sends no annotation.
    act(() => r.result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    expect(p.bodies[1].metadata.annotations).toBeUndefined()
  })

  it('keeps unknown fields of the document in the PUT body, but not status', async () => {
    const stored = {
      ...doc('a'),
      extra: { kept: true },
      spec: { nodes: [{ id: 'a', image: 'img', future: 1 }], futureField: ['x'] },
      status: { phase: 'x' },
    } as unknown as Doc
    const p = puts(ok(2))
    mockFetch({ [GET]: { body: got(stored) }, [PUT]: p.route })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change((d) => setLabels(d, { team: 'x' })))
    await tick(SAVE_DEBOUNCE_MS)
    const body = p.bodies[0] as unknown as Record<string, unknown>
    expect(body.extra).toEqual({ kept: true })
    expect(body.spec).toEqual({ nodes: [{ id: 'a', image: 'img', future: 1 }], futureField: ['x'] })
    expect(body).not.toHaveProperty('status')
  })

  it('loads again on a later revision after the pipeline was missing', async () => {
    let served: MockAnswer = { status: 404, body: { error: 'no pipeline pl' } }
    const f = mockFetch({ [GET]: () => served })
    const { result } = setup()
    await tick(0)
    expect(result.current.status).toBe('missing')
    env(5)
    await tick(0)
    served = { body: got(doc('a'), 6) }
    env(6)
    await tick(0)
    expect(f.callsTo(GET)).toHaveLength(2)
    expect(result.current.status).toBe('ready')
    expect(result.current.doc).toEqual(doc('a'))
  })

  it('sets returnValue in the leave prompt', async () => {
    mockFetch({ [GET]: { body: got(doc('a')) }, [PUT]: ok(2) })
    const { result } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    const e = new Event('beforeunload', { cancelable: true }) as BeforeUnloadEvent
    let set = false
    Object.defineProperty(e, 'returnValue', { set: () => (set = true), get: () => '' })
    window.dispatchEvent(e)
    expect(set).toBe(true)
  })

  describe('preconditions', () => {
    const CONFLICT = 'pl was changed elsewhere; your version replaced it'
    const changedSince = (cur: number | ''): MockAnswer => {
      const msg = 'Pipeline pl was changed since it was read'
      return { status: 412, body: { error: msg, message: msg, objectRevision: cur === '' ? '' : objRev(cur) } }
    }
    const lostAnswer = () => {
      throw new TypeError('Failed to fetch')
    }
    const ifMatch = (f: ReturnType<typeof mockFetch>) => f.callsTo(PUT).map((c) => c.headers.get('If-Match'))
    const ifNoneMatch = (f: ReturnType<typeof mockFetch>) => f.callsTo(PUT).map((c) => c.headers.get('If-None-Match'))
    const tag = (n: number) => `"${objRev(n)}"`

    it('sends If-Match with the revision read, then with the revision each save got', async () => {
      const p = puts(ok(2), ok(3))
      const f = mockFetch({ [GET]: { body: got(doc('a'), 1) }, [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS)
      act(() => result.current.change(doc('a', 'b', 'c')))
      await tick(SAVE_DEBOUNCE_MS)
      expect(ifMatch(f)).toEqual([tag(1), tag(2)])
      expect(ifNoneMatch(f)).toEqual([null, null])
    })

    it('creating: the first save sends If-None-Match: *, the next If-Match with the revision it got', async () => {
      const p = puts(ok(1), ok(2))
      const f = mockFetch({ [GET]: { status: 404, body: { error: 'no pipeline pl' } }, [PUT]: p.route })
      const { result } = setup({ create: true })
      await tick(0)
      act(() => result.current.change(doc('a')))
      await tick(SAVE_DEBOUNCE_MS)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS)
      expect(ifNoneMatch(f)).toEqual(['*', null])
      expect(ifMatch(f)).toEqual([null, tag(1)])
    })

    it('creating: a 412 says the name is taken, keeps the document, retries nothing and stays in create mode', async () => {
      const taken: MockAnswer = { status: 412, body: { error: 'Pipeline pl already exists', message: 'Pipeline pl already exists', objectRevision: objRev(4) } }
      const p = puts(taken)
      const f = mockFetch({ [GET]: { status: 404, body: { error: 'no pipeline pl' } }, [PUT]: p.route })
      const { result } = setup({ create: true })
      await tick(0)
      act(() => result.current.change(doc('a')))
      await tick(SAVE_DEBOUNCE_MS)
      expect(result.current.save).toEqual({ kind: 'error', message: 'A pipeline named pl already exists' })
      expect(result.current.doc).toEqual(doc('a'))
      expect(result.current.dirty).toBe(true)
      expect(result.current.exists).toBe(false)
      expect(result.current.existed).toBe(false)
      await tick(SAVE_DEBOUNCE_MS * 3)
      expect(f.callsTo(PUT)).toHaveLength(1)
      expect(f.callsTo(GET)).toHaveLength(1)
      // Still a create: a retry asks again that nothing is stored.
      act(() => result.current.retry())
      await tick(0)
      expect(ifNoneMatch(f)).toEqual(['*', '*'])
      expect(screen.queryByText(CONFLICT)).toBeNull()
    })

    it('on a 412 reads, says once that its version replaced the other, and saves again against the read revision', async () => {
      const g = reads({ body: got(doc('a'), 1) }, { body: got(doc('x'), 5) })
      const p = puts(changedSince(5), ok(6))
      const f = mockFetch({ [GET]: g.route, [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS)
      expect(f.callsTo(GET)).toHaveLength(2)
      expect(p.bodies).toEqual([doc('a', 'b'), doc('a', 'b')])
      expect(ifMatch(f)).toEqual([tag(1), tag(5)])
      expect(screen.getAllByText(CONFLICT)).toHaveLength(1)
      expect(screen.queryByText(CHANGED)).toBeNull()
      expect(result.current.save).toEqual({ kind: 'applied', revision: 6 })
      expect(result.current.dirty).toBe(false)
      expect(result.current.doc).toEqual(doc('a', 'b'))
      await tick(SAVE_DEBOUNCE_MS * 2)
      expect(f.callsTo(PUT)).toHaveLength(2)
    })

    it('on a 412 whose read finds its own document stored adopts the revision silently and sends nothing more', async () => {
      const g = reads({ body: got(doc('a'), 1) }, { body: got(doc('a', 'b'), 3) })
      const p = puts(changedSince(3), ok(4))
      const f = mockFetch({ [GET]: g.route, [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS * 3)
      expect(f.callsTo(PUT)).toHaveLength(1)
      expect(result.current.dirty).toBe(false)
      expect(result.current.save.kind).not.toBe('error')
      expect(screen.queryByText(CONFLICT)).toBeNull()
      act(() => result.current.change(doc('a', 'b', 'c')))
      await tick(SAVE_DEBOUNCE_MS)
      expect(ifMatch(f)).toEqual([tag(1), tag(3)])
    })

    it('stops after three 412s in a row with a conflict, and Retry starts over', async () => {
      const g = reads({ body: got(doc('a'), 1) }, { body: got(doc('x'), 2) }, { body: got(doc('y'), 3) })
      const p = puts(changedSince(2), changedSince(3), changedSince(4), ok(5))
      const f = mockFetch({ [GET]: g.route, [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS)
      expect(f.callsTo(PUT)).toHaveLength(3)
      // No read after the third: it stops there.
      expect(f.callsTo(GET)).toHaveLength(3)
      expect(result.current.save).toEqual({ kind: 'conflict', message: 'pl keeps changing elsewhere' })
      expect(result.current.dirty).toBe(true)
      expect(result.current.doc).toEqual(doc('a', 'b'))
      expect(screen.getAllByText(CONFLICT)).toHaveLength(1)
      await tick(SAVE_DEBOUNCE_MS * 3)
      expect(f.callsTo(PUT)).toHaveLength(3)

      act(() => result.current.retry())
      await tick(0)
      expect(f.callsTo(PUT)).toHaveLength(4)
      expect(ifMatch(f)).toEqual([tag(1), tag(2), tag(3), tag(3)])
      expect(result.current.save).toEqual({ kind: 'applied', revision: 5 })
      expect(result.current.dirty).toBe(false)
      expect(screen.getAllByText(CONFLICT)).toHaveLength(1)
    })

    it('after a lost answer, the next save reads once, adopts the revision of its own document found stored, and says nothing', async () => {
      let served = got(doc('a'), 1)
      const p = puts(lostAnswer, ok(3))
      const f = mockFetch({ [GET]: () => ({ body: served }), [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS)
      expect(result.current.save.kind).toBe('error')
      // The write landed all the same; no event says so.
      served = got(doc('a', 'b'), 2)
      act(() => result.current.change(doc('a', 'b', 'c')))
      await tick(SAVE_DEBOUNCE_MS)
      expect(f.callsTo(GET)).toHaveLength(2)
      expect(p.bodies).toEqual([doc('a', 'b'), doc('a', 'b', 'c')])
      expect(ifMatch(f)).toEqual([tag(1), tag(2)])
      expect(screen.queryByText(CONFLICT)).toBeNull()
      expect(screen.queryByText(CHANGED)).toBeNull()
      expect(result.current.save).toEqual({ kind: 'applied', revision: 3 })
      expect(result.current.dirty).toBe(false)
    })

    it('after a lost answer that did not land, the next save reads once and keeps the revision it had, silently', async () => {
      const p = puts(lostAnswer, ok(2))
      const f = mockFetch({ [GET]: { body: got(doc('a'), 1) }, [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS)
      act(() => result.current.retry())
      await tick(0)
      expect(f.callsTo(GET)).toHaveLength(2)
      expect(ifMatch(f)).toEqual([tag(1), tag(1)])
      expect(screen.queryByText(CONFLICT)).toBeNull()
      expect(result.current.save).toEqual({ kind: 'applied', revision: 2 })
    })

    it('a retry after a lost answer that landed reads, finds the document stored and sends nothing', async () => {
      let served = got(doc('a'), 1)
      const p = puts(lostAnswer)
      const f = mockFetch({ [GET]: () => ({ body: served }), [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS)
      served = got(doc('a', 'b'), 2)
      act(() => result.current.retry())
      await tick(SAVE_DEBOUNCE_MS * 2)
      expect(f.callsTo(GET)).toHaveLength(2)
      expect(f.callsTo(PUT)).toHaveLength(1)
      expect(result.current.dirty).toBe(false)
      expect(result.current.save.kind).not.toBe('error')
      expect(screen.queryByText(CONFLICT)).toBeNull()
    })

    it('after a lost answer, when another writer changed it, the next save says so once and saves against the read revision', async () => {
      let served = got(doc('a'), 1)
      const p = puts(lostAnswer, ok(5))
      const f = mockFetch({ [GET]: () => ({ body: served }), [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS)
      served = got(doc('x'), 4)
      act(() => result.current.change(doc('a', 'b', 'c')))
      await tick(SAVE_DEBOUNCE_MS)
      expect(f.callsTo(GET)).toHaveLength(2)
      expect(ifMatch(f)).toEqual([tag(1), tag(4)])
      expect(screen.getAllByText(CONFLICT)).toHaveLength(1)
      expect(screen.queryByText(CHANGED)).toBeNull()
      expect(result.current.save).toEqual({ kind: 'applied', revision: 5 })
    })

    it('takes the revision a timed-out save got: the retry reads nothing and sends If-Match with it', async () => {
      const late: MockAnswer = { status: 504, body: { revision: 2, message: 'the applier did not report within 10s', error: 'the applier did not report within 10s', objectRevision: objRev(2) } }
      const p = puts(late, ok(3))
      const f = mockFetch({ [GET]: { body: got(doc('a'), 1) }, [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS)
      expect(result.current.save).toEqual({ kind: 'error', message: 'the applier did not report within 10s' })
      act(() => result.current.retry())
      await tick(0)
      expect(f.callsTo(GET)).toHaveLength(1)
      expect(ifMatch(f)).toEqual([tag(1), tag(2)])
    })

    it('saves against the revision of a change elsewhere it read while dirty, with one toast', async () => {
      let served = got(doc('a'), 1)
      const p = puts(ok(6))
      const f = mockFetch({ [GET]: () => ({ body: served }), [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      served = got(doc('x'), 5)
      env(5)
      await tick(SAVE_DEBOUNCE_MS)
      expect(ifMatch(f)).toEqual([tag(5)])
      expect(screen.getAllByText(CHANGED)).toHaveLength(1)
      expect(screen.queryByText(CONFLICT)).toBeNull()
    })

    it('says nothing more on a 412 after it already said the pipeline was changed elsewhere', async () => {
      const g = reads({ body: got(doc('a'), 1) }, { body: got(doc('x'), 5) }, { body: got(doc('y'), 6) })
      const p = puts(changedSince(6), ok(7))
      const f = mockFetch({ [GET]: g.route, [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      env(5)
      await tick(SAVE_DEBOUNCE_MS)
      expect(f.callsTo(GET)).toHaveLength(3)
      expect(ifMatch(f)).toEqual([tag(5), tag(6)])
      expect(screen.getAllByText(CHANGED)).toHaveLength(1)
      expect(screen.queryByText(CONFLICT)).toBeNull()
      expect(result.current.save).toEqual({ kind: 'applied', revision: 7 })
    })

    it('saves a pipeline deleted elsewhere under unsaved edits with If-None-Match: *', async () => {
      let served: MockAnswer = { body: got(doc('a'), 1) }
      const p = puts(ok(6))
      const f = mockFetch({ [GET]: () => served, [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      served = { status: 404, body: { error: 'no pipeline pl' } }
      env(4)
      await tick(SAVE_DEBOUNCE_MS)
      expect(ifNoneMatch(f)).toEqual(['*'])
      expect(ifMatch(f)).toEqual([null])
    })

    it('a 412 answering after the editor left sends nothing more and says once the changes were not saved', async () => {
      const p = puts('hold')
      const f = mockFetch({ [GET]: { body: got(doc('a'), 1) }, [PUT]: p.route })
      const { result, leave } = setupLeaving()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS)
      act(() => leave())
      p.release(changedSince(5))
      await tick(SAVE_DEBOUNCE_MS * 2)
      expect(f.callsTo(GET)).toHaveLength(1)
      expect(f.callsTo(PUT)).toHaveLength(1)
      expect(screen.getAllByText(NOT_SAVED)).toHaveLength(1)
      expect(screen.queryByText(CONFLICT)).toBeNull()
    })

    it('a 412 answering after discard sends nothing more', async () => {
      const p = puts('hold')
      const f = mockFetch({ [GET]: { body: got(doc('a'), 1) }, [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS)
      let discarded!: Promise<void>
      act(() => {
        discarded = result.current.discard()
      })
      p.release(changedSince(5))
      await act(() => discarded)
      await tick(SAVE_DEBOUNCE_MS * 2)
      expect(f.callsTo(GET)).toHaveLength(1)
      expect(f.callsTo(PUT)).toHaveLength(1)
      expect(screen.queryByText(CONFLICT)).toBeNull()
    })

    it('gives the revision it holds for a delete, and reads again on resume when asked', async () => {
      let served = got(doc('a'), 1)
      const p = puts(ok(2))
      const f = mockFetch({ [GET]: () => ({ body: served }), [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS)
      await act(() => result.current.discard())
      expect(result.current.objectRevision()).toBe(objRev(2))
      served = got(doc('x'), 4)
      act(() => result.current.resume({ read: true }))
      await tick(0)
      expect(f.callsTo(GET)).toHaveLength(2)
      expect(result.current.doc).toEqual(doc('x'))
      expect(result.current.objectRevision()).toBe(objRev(4))
    })

    const UNKNOWN_REVISION = 'The console did not say which version of the pipeline is stored, so nothing was saved.'
    const taken: MockAnswer = { status: 412, body: { error: 'Pipeline pl already exists', message: 'Pipeline pl already exists', objectRevision: objRev(9) } }

    it('creating: after a lost answer, another’s pipeline found by the next save is not written over', async () => {
      let served: MockAnswer = { status: 404, body: { error: 'no pipeline pl' } }
      const p = puts(lostAnswer, taken)
      const f = mockFetch({ [GET]: () => served, [PUT]: p.route })
      const { result } = setup({ create: true })
      await tick(0)
      act(() => result.current.change(doc('a')))
      await tick(SAVE_DEBOUNCE_MS)
      served = { body: got(doc('x'), 9) }
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS)
      expect(f.callsTo(GET)).toHaveLength(2)
      expect(ifNoneMatch(f)).toEqual(['*', '*'])
      expect(ifMatch(f)).toEqual([null, null])
      expect(result.current.save).toEqual({ kind: 'error', message: 'A pipeline named pl already exists' })
      expect(result.current.doc).toEqual(doc('a', 'b'))
      expect(result.current.exists).toBe(false)
      await tick(SAVE_DEBOUNCE_MS * 3)
      expect(f.callsTo(PUT)).toHaveLength(2)
    })

    it('creating: after a lost answer, another’s pipeline found by a read on a change elsewhere is not written over', async () => {
      let served: MockAnswer = { status: 404, body: { error: 'no pipeline pl' } }
      const p = puts(lostAnswer, taken)
      const f = mockFetch({ [GET]: () => served, [PUT]: p.route })
      const { result } = setup({ create: true })
      await tick(0)
      env(5)
      act(() => result.current.change(doc('a')))
      await tick(SAVE_DEBOUNCE_MS)
      served = { body: got(doc('x'), 6) }
      env(6)
      await tick(0)
      expect(f.callsTo(GET)).toHaveLength(2)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS)
      // The read settled it: the save reads nothing more.
      expect(f.callsTo(GET)).toHaveLength(2)
      expect(ifNoneMatch(f)).toEqual(['*', '*'])
      expect(result.current.save).toEqual({ kind: 'error', message: 'A pipeline named pl already exists' })
      expect(screen.queryByText(CHANGED)).toBeNull()
    })

    it('after a lost answer, a read without an object revision fails the save: nothing is written blind', async () => {
      let served: MockAnswer = { body: got(doc('a'), 1) }
      const p = puts(lostAnswer, ok(3))
      const f = mockFetch({ [GET]: () => served, [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS)
      const { objectRevision: _drop, ...bare } = got(doc('x'), 2)
      void _drop
      served = { body: bare }
      act(() => result.current.retry())
      await tick(SAVE_DEBOUNCE_MS * 2)
      expect(f.callsTo(GET)).toHaveLength(2)
      expect(f.callsTo(PUT)).toHaveLength(1)
      expect(result.current.save).toEqual({ kind: 'error', message: UNKNOWN_REVISION })
      expect(result.current.dirty).toBe(true)
    })

    it('sends no PUT without a precondition: a pipeline read without an object revision is not saved', async () => {
      const { objectRevision: _drop, ...bare } = got(doc('a'), 1)
      void _drop
      const p = puts(ok(2))
      const f = mockFetch({ [GET]: { body: bare }, [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS * 3)
      // One read before the save, still no revision: nothing sent.
      expect(f.callsTo(GET)).toHaveLength(2)
      expect(f.callsTo(PUT)).toHaveLength(0)
      expect(result.current.save).toEqual({ kind: 'error', message: UNKNOWN_REVISION })
    })

    it('gives no revision for a delete while it is unsure what is stored', async () => {
      const p = puts(lostAnswer)
      mockFetch({ [GET]: { body: got(doc('a'), 1) }, [PUT]: p.route })
      const { result } = setup()
      await tick(0)
      act(() => result.current.change(doc('a', 'b')))
      await tick(SAVE_DEBOUNCE_MS)
      expect(result.current.objectRevision()).toBeUndefined()
    })
  })
})

describe('usePipelineEditor on a route change', () => {
  const DEV = 'PUT /api/envs/p/dev/bundle/pipeline/pl?wait=10'
  const PROD = 'PUT /api/envs/p/prod/bundle/pipeline/pl?wait=10'
  const PL2 = 'PUT /api/envs/p/dev/bundle/pipeline/pl2?wait=10'
  const routes = (put: (req: MockRequest) => MockAnswer | Promise<MockAnswer>) => ({
    'GET /api/envs/p/dev/pipelines/pl': { body: got(doc('a'), 1) },
    'GET /api/envs/p/prod/pipelines/pl': { body: got(doc('p'), 1) },
    'GET /api/envs/p/dev/pipelines/pl2': { body: got(doc('q'), 1) },
    [DEV]: put,
    [PROD]: put,
    [PL2]: put,
  })

  it.each([
    ['environment', { project: 'p', env: 'prod', name: 'pl' }],
    ['pipeline', { project: 'p', env: 'dev', name: 'pl2' }],
  ])('sends a pending document to its own pipeline when the %s changes', async (_, next) => {
    const p = puts(ok(2))
    const f = mockFetch(routes(p.route))
    const { result, rerender } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    rerender(next)
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(DEV)).toHaveLength(1)
    expect(p.bodies).toEqual([doc('a', 'b')])
    expect(f.callsTo(PROD)).toHaveLength(0)
    expect(f.callsTo(PL2)).toHaveLength(0)
  })

  it.each([
    ['environment', { project: 'p', env: 'prod', name: 'pl' }],
    ['pipeline', { project: 'p', env: 'dev', name: 'pl2' }],
  ])('finishes a save in flight and the newer change to its own pipeline when the %s changes', async (_, next) => {
    const p = puts('hold', ok(3))
    const f = mockFetch(routes(p.route))
    const { result, rerender } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    act(() => result.current.change(doc('a', 'b', 'c')))
    rerender(next)
    p.release(ok(2))
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo(DEV)).toHaveLength(2)
    expect(p.bodies).toEqual([doc('a', 'b'), doc('a', 'b', 'c')])
    expect(f.callsTo(PROD)).toHaveLength(0)
    expect(f.callsTo(PL2)).toHaveLength(0)
  })

  it.each([
    ['clean', false],
    ['dirty', true],
  ])('a left editor (%s) whose last save hears a foreign revision neither reloads nor toasts', async (_, dirty) => {
    const p = puts('hold', ok(3))
    const f = mockFetch(routes(p.route))
    const { result, rerender } = setup()
    await tick(0)
    act(() => result.current.change(doc('a', 'b')))
    await tick(SAVE_DEBOUNCE_MS)
    if (dirty) act(() => result.current.change(doc('a', 'b', 'c')))
    env(9)
    rerender({ project: 'p', env: 'prod', name: 'pl' })
    p.release(ok(2))
    await tick(SAVE_DEBOUNCE_MS * 2)
    expect(f.callsTo('GET /api/envs/p/dev/pipelines/pl')).toHaveLength(1)
    expect(f.callsTo('GET /api/envs/p/prod/pipelines/pl')).toHaveLength(1)
    expect(screen.queryByText(CHANGED)).toBeNull()
    expect(f.callsTo(PROD)).toHaveLength(0)
  })
})
