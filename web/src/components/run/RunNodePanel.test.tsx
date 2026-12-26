import { QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import type { ReactNode } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { withLive } from '../../lib/flow'
import { formatBytes } from '../../lib/format'
import { pageBytes } from '../../lib/streamLines'
import { maxWindowPages } from '../../lib/streamWindow'
import type { GPUSample, LogLine, LogsPage, RillDetail, RunDetail, Sample } from '../../lib/types'
import { fakeStream, streamBytesKey, type FakeStream } from '../../test/fakeStream'
import { testQueryClient } from '../../test/render'
import { FakeEventSource, mockFetch, type Route } from '../../test/server'
import { TooltipProvider } from '../ui/tooltip'
import { ConfigTab } from './ConfigTab'
import { LogsTab, maxLineChars } from './LogsTab'
import { MetricsTab } from './MetricsTab'
import { OutputTab } from './OutputTab'
import { RunNodePanel } from './RunNodePanel'

const xss = '<img src=x onerror=alert(1)>'
const base = '/api/envs/p/dev/runs/uid-1'

function run(over: Partial<RunDetail> = {}): RunDetail {
  return {
    v: 1,
    uid: 'uid-1',
    name: 'etl-abc',
    namespace: 'p-dev',
    pipeline: 'etl',
    phase: 'running',
    startedBy: { via: 'console' },
    recordedAt: '2026-12-14T10:00:05Z',
    pipelineSpec: {
      nodes: [
        { id: 'src', image: 'reg.test/src:1', outputs: ['rows', 'errors'], config: { url: 'https://x.test', token: '***' }, resources: { limits: { memory: '512Mi' } } },
        { id: 'work', image: 'reg.test/work:1', input: {} },
        { id: 'par', image: 'reg.test/par:1', input: {}, parallel: { maxReplicas: 3 } },
      ],
      edges: [
        { from: 'src', port: 'rows', to: 'work' },
        { from: 'src', port: 'rows', to: 'par' },
      ],
    },
    resolved: [
      { id: 'src', image: 'reg.test/src@sha256:1', argv: ['/bin/src', '--fast'], mode: 'replay', outputs: [{ name: 'rows' }, { name: 'errors' }] },
      { id: 'work', image: 'reg.test/work@sha256:2', mode: 'replay' },
      { id: 'par', image: 'reg.test/par@sha256:3', parallel: { maxReplicas: 3, batchBytes: 1024, scaleAtBacklog: 2048, process: 'batch', drainSeconds: 30 } },
    ],
    nodes: [
      { id: 'src', phase: 'succeeded', attempt: 2, restarts: 1, ports: [{ name: 'rows', bytes: 2048, sealed: true }], metrics: { rows_written: 1200, lag_seconds: 0.25 } },
      { id: 'work', phase: 'running', attempt: 1, restarts: 0 },
      { id: 'par', phase: 'running', attempt: 0, restarts: 0, replicas: 2 },
    ],
    final: false,
    full: true,
    bytes: 2048,
    live: true,
    ...over,
  }
}

function wrap(ui: ReactNode) {
  return render(
    <QueryClientProvider client={testQueryClient()}>
      <TooltipProvider>{ui}</TooltipProvider>
    </QueryClientProvider>,
  )
}

function line(seq: number, msg: string, over: Partial<LogLine> = {}): LogLine {
  return { seq, ts: '2026-12-14T10:00:00Z', node: 'src', attempt: 2, slot: '0', msg, ...over }
}

function page(lines: LogLine[], next = lines.at(-1)?.seq ?? 0): LogsPage {
  return { source: 'history', node: 'src', attempt: 2, slot: '0', lines, next }
}

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
  vi.restoreAllMocks()
})

describe('OutputTab', () => {
  const target = (port = 'rows') => ({ project: 'p', env: 'dev', run: 'uid-1', node: 'src', port })
  const finished = (over: Partial<RunDetail> = {}) => run({ phase: 'succeeded', live: false, final: true, ...over })

  // serve answers the byte range route of each port from its fake stream.
  function serve(streams: Record<string, FakeStream>) {
    return mockFetch(Object.fromEntries(Object.entries(streams).map(([port, s]) => [streamBytesKey(target(port)), s.route])))
  }

  // text is whole lines numbered from 0, at least total bytes long.
  function text(total: number): string {
    let s = ''
    for (let i = 0; s.length < total; i++) s += `line ${i} ${'x'.repeat(1 + (i % 50))}\n`
    return s
  }

  // tall makes the rows' box report a height far past what it shows, so
  // that only a scroll near an edge reads more.
  const tall = () => vi.spyOn(HTMLElement.prototype, 'scrollHeight', 'get').mockReturnValue(1e7)

  beforeEach(() => {
    // jsdom lays nothing out: these give the virtualizer a view to fill.
    vi.spyOn(HTMLElement.prototype, 'clientHeight', 'get').mockReturnValue(400)
    vi.spyOn(HTMLElement.prototype, 'offsetHeight', 'get').mockReturnValue(20)
  })

  it('shows JSON lines as a table, cells cut at 200 characters, the whole record aside', async () => {
    const long = 'y'.repeat(300)
    serve({ rows: fakeStream({ data: `${JSON.stringify({ id: 1, name: 'a', long })}\n${JSON.stringify({ id: 2, extra: { k: true } })}\n`, sealed: true }) })
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    const table = await screen.findByRole('table')
    expect(within(table).getAllByRole('columnheader').map((h) => h.textContent)).toEqual(['id', 'name', 'long', 'extra'])
    expect(within(table).getByText(`${'y'.repeat(200)}…`)).toBeInTheDocument()
    expect(within(table).getByText('{"k":true}')).toBeInTheDocument()

    fireEvent.click(within(table).getAllByRole('row')[1])
    expect(screen.getByText('Record at byte 0')).toBeInTheDocument()
    expect((screen.getByLabelText('Record at byte 0') as HTMLTextAreaElement).value).toContain(long)
  })

  it('shows lines that are not JSON objects as text lines', async () => {
    serve({ rows: fakeStream({ data: 'plain one\n[1,2]\nbase64:AAEC\n', sealed: true }) })
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    expect(await screen.findByText('plain one')).toBeInTheDocument()
    expect(screen.getByText('[1,2]')).toBeInTheDocument()
    expect(screen.getByText('base64:AAEC')).toBeInTheDocument()
    expect(screen.queryByRole('table')).not.toBeInTheDocument()
  })

  it('renders markup in records as text', async () => {
    serve({ rows: fakeStream({ data: `${xss}\n${JSON.stringify({ html: xss })}\n`, sealed: true }) })
    const { container } = wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    expect(await screen.findByText(xss)).toBeInTheDocument()
    expect(container.querySelector('img')).toBeNull()
  })

  it('shows a line that is not an object, or is cut, across a table’s row', async () => {
    // The first 100 lines make it a table; the lines after them do not.
    const objects = Array.from({ length: 100 }, (_, i) => `{"a":${i},"b":${i}}\n`).join('')
    serve({ rows: fakeStream({ data: `${objects}not json\n${'q'.repeat(pageBytes + 10)}\n{"a":"last"}\n`, sealed: true }) })
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    const table = await screen.findByRole('table')
    expect(within(table).getAllByRole('columnheader').map((h) => h.textContent)).toEqual(['a', 'b'])
    const box = screen.getByRole('log', { name: 'Records' })
    await act(async () => {
      box.scrollTop = 95 * 20
      fireEvent.scroll(box)
    })
    const plain = await screen.findByText('not json')
    expect(plain.closest('td')).toHaveAttribute('colspan', '2')
    // The size shown is what was read of the line: its whole size is not known.
    expect(screen.getByText(/^… \d+ KB of a longer line; download the stream to see it whole$/).closest('td')).toHaveAttribute('colspan', '2')
    expect(screen.getByText('q'.repeat(200))).toBeInTheDocument()
  })

  it('opens a finished run at the start, with no Follow, and ends with End of stream', async () => {
    serve({ rows: fakeStream({ data: 'one\ntwo\n', sealed: true }) })
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    expect(await screen.findByText('one')).toBeInTheDocument()
    expect(screen.getByText('two')).toBeInTheDocument()
    expect(await screen.findByText('End of stream')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Follow' })).not.toBeInTheDocument()
  })

  it('follows a live run, stops when scrolled up, and jumps to the latest', async () => {
    tall()
    const s = fakeStream({ data: 'a\nb\n' })
    serve({ rows: s })
    const user = userEvent.setup()
    wrap(<OutputTab project="p" env="dev" record={run()} nodeId="src" />)
    expect(await screen.findByText('b')).toBeInTheDocument()
    const follow = screen.getByRole('button', { name: 'Follow' })
    expect(follow).toHaveAttribute('aria-pressed', 'true')
    s.append('c\n')
    expect(await screen.findByText('c', undefined, { timeout: 2500 })).toBeInTheDocument()
    const box = screen.getByRole('log', { name: 'Records' })
    expect(box.scrollTop).toBe(1e7)

    await act(async () => {
      box.scrollTop = 100
      fireEvent.scroll(box)
    })
    expect(follow).toHaveAttribute('aria-pressed', 'false')
    await user.click(screen.getByRole('button', { name: 'Jump to latest' }))
    expect(screen.getByRole('button', { name: 'Follow' })).toHaveAttribute('aria-pressed', 'true')
    expect(screen.queryByRole('button', { name: 'Jump to latest' })).not.toBeInTheDocument()
  })

  it('says earlier data was trimmed for a trimmed start', async () => {
    const data = 'gone 1\ngone 2\nkept 1\nkept 2\n'
    serve({ rows: fakeStream({ data, trimmed: 14, sealed: true }) })
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    expect(await screen.findByText('kept 1')).toBeInTheDocument()
    expect(screen.getByText('Earlier data was trimmed')).toBeInTheDocument()
    expect(screen.queryByText('gone 1')).not.toBeInTheDocument()
  })

  it('marks the trimmed bytes after a kept head with a divider', async () => {
    // A head of 6 bytes, 12 trimmed after it, then the rest.
    const data = 'h1\nh2\nxxxxxxxxxxx\nafter\n'
    serve({ rows: fakeStream({ data, head: 6, trimmed: 18, sealed: true }) })
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    expect(await screen.findByText('after')).toBeInTheDocument()
    expect(screen.getByText('h1')).toBeInTheDocument()
    expect(screen.getByText('12 B trimmed')).toBeInTheDocument()
    expect(screen.queryByText('xxxxxxxxxxx')).not.toBeInTheDocument()
  })

  it('tells of a kept head not yet read when the window begins at the trim point, and goes to its start', async () => {
    tall()
    // A head of 3 bytes, then more than a page trimmed, then the rest.
    const trimmedTo = 3 + pageBytes + 100
    const data = 'h1\n' + 'z'.repeat(trimmedTo - 4) + '\n' + 'tail 1\ntail 2\n'
    serve({ rows: fakeStream({ data, head: 3, trimmed: trimmedTo, sealed: true }) })
    const user = userEvent.setup()
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    expect(await screen.findByText('h1')).toBeInTheDocument()
    const bar = screen.getByRole('slider', { name: 'Position in stream' })
    fireEvent.change(bar, { target: { value: String(trimmedTo - 5) } })
    fireEvent.pointerUp(bar)
    expect(await screen.findByText('tail 1')).toBeInTheDocument()
    expect(screen.getByText('Earlier data was trimmed. The start of the stream is kept.')).toBeInTheDocument()
    expect(screen.queryByText('h1')).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Go to start' }))
    expect(await screen.findByText('h1')).toBeInTheDocument()
  })

  it('says an atomic port of a live run releases its data when the node finishes', async () => {
    serve({ rows: fakeStream() })
    const record = run({
      resolved: [{ id: 'src', image: 'reg.test/src@sha256:1', mode: 'atomic', outputs: [{ name: 'rows' }] }],
      nodes: [{ id: 'src', phase: 'running', attempt: 1, restarts: 0, ports: [{ name: 'rows', bytes: 0 }] }],
    })
    wrap(<OutputTab project="p" env="dev" record={record} nodeId="src" />)
    expect(await screen.findByText('No records yet')).toBeInTheDocument()
    expect(screen.getByText('This port releases its data when the node finishes.')).toBeInTheDocument()
  })

  it('says nothing has been written to an empty port', async () => {
    serve({ rows: fakeStream({ sealed: true }) })
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    expect(await screen.findByText('No records')).toBeInTheDocument()
    expect(screen.getByText('Nothing has been written to this port.')).toBeInTheDocument()
  })

  it('says the stream is gone on 404, and cannot be read on 500 with a retry', async () => {
    const s = fakeStream({ data: 'back\n', sealed: true })
    s.answerNext({ status: 404, body: { error: 'run uid-1 has no stream src/rows' } })
    serve({ rows: s })
    const { unmount } = wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    expect(await screen.findByText('This stream is gone')).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    unmount()

    s.answerNext({ status: 500, body: { error: 'boom' } })
    const user = userEvent.setup()
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    expect(await screen.findByText('The stream cannot be read')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Retry' }))
    expect(await screen.findByText('back')).toBeInTheDocument()
  })

  it('shows the position bar only past a page; End and Start jump there', async () => {
    const small = fakeStream({ data: 'one\n', sealed: true })
    serve({ rows: small })
    const { unmount } = wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    expect(await screen.findByText('one')).toBeInTheDocument()
    expect(screen.queryByRole('slider', { name: 'Position in stream' })).not.toBeInTheDocument()
    unmount()

    tall()
    const data = text(3 * pageBytes)
    const lines = data.split('\n').slice(0, -1)
    const s = fakeStream({ data, sealed: true })
    serve({ rows: s })
    const user = userEvent.setup()
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    expect(await screen.findByText(lines[0])).toBeInTheDocument()
    expect(screen.getByRole('slider', { name: 'Position in stream' })).toBeInTheDocument()
    expect(screen.getByText(`0 B of ${formatBytes(s.released)}`)).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'End' }))
    const box = await screen.findByRole('log', { name: 'Records' })
    await act(async () => fireEvent.scroll(box))
    expect(await screen.findByText(lines.at(-1)!)).toBeInTheDocument()
    expect(screen.queryByText(lines[0])).not.toBeInTheDocument()
    expect(screen.getByText('End of stream')).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'Start' }))
    expect(await screen.findByText(lines[0])).toBeInTheDocument()
    expect(screen.getByText(`0 B of ${formatBytes(s.released)}`)).toBeInTheDocument()
  })

  it('reads the next page when scrolled near the bottom, and keeps the rows in view when earlier lines come', async () => {
    tall()
    const data = text(3 * pageBytes)
    const s = fakeStream({ data, sealed: true })
    serve({ rows: s })
    const user = userEvent.setup()
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    let box = await screen.findByRole('log', { name: 'Records' })
    const before = s.reads.length
    await act(async () => {
      box.scrollTop = 1e7 - 500
      fireEvent.scroll(box)
    })
    await waitFor(() => expect(s.reads.length).toBeGreaterThan(before))
    expect(s.reads.at(-1)).toBeGreaterThan(0)

    // From the end, a scroll near the top reads the page before; the rows
    // in view stay where they are: the box scrolls down by what came.
    await user.click(screen.getByRole('button', { name: 'End' }))
    box = await screen.findByRole('log', { name: 'Records' })
    const reads = s.reads.length
    await act(async () => {
      box.scrollTop = 50
      fireEvent.scroll(box)
    })
    await waitFor(() => expect(s.reads.length).toBeGreaterThan(reads))
    await waitFor(() => expect(box.scrollTop).toBeGreaterThan(50 + 18 * 100))
  })

  it('comes to rest when the window fits in the view, and reads the other way only on a move that way', async () => {
    // Lines longer than a page are a cut row a page or two each: the
    // capped window is a few dozen rows, inside the view (near both edges,
    // jsdom's box has no height), and the stream is longer than it holds.
    let data = ''
    for (let i = 0; i < maxWindowPages + 8; i++) data += `L${i}${'a'.repeat(pageBytes + 100)}\n`
    const s = fakeStream({ data, sealed: true })
    serve({ rows: s })
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    const first = (t: string) => t.startsWith('L0a')
    expect(await screen.findByText(first)).toBeInTheDocument()
    const box = screen.getByRole('log', { name: 'Records' })
    const rest = async () => {
      const n = s.reads.length
      await act(() => new Promise((r) => setTimeout(r, 300)))
      expect(s.reads.length).toBe(n)
    }
    await rest()

    // Moves down read on until the window gives up its start.
    for (let i = 0; i < 4 * maxWindowPages && screen.queryByText(first); i++) {
      const n = s.reads.length
      fireEvent.wheel(box, { deltaY: 100 })
      await waitFor(() => expect(s.reads.length).toBeGreaterThan(n))
    }
    expect(screen.queryByText(first)).not.toBeInTheDocument()
    await rest()

    // A move up reads before the window, then rests again.
    const top = Math.max(...s.reads)
    const n = s.reads.length
    fireEvent.wheel(box, { deltaY: -100 })
    await waitFor(() => expect(s.reads.length).toBeGreaterThan(n))
    expect(s.reads.at(-1)).toBeLessThan(top)
    await rest()
  })

  it('stops following on a key or a pointer on the rows', async () => {
    tall()
    serve({ rows: fakeStream({ data: 'a\nb\n' }) })
    const user = userEvent.setup()
    wrap(<OutputTab project="p" env="dev" record={run()} nodeId="src" />)
    expect(await screen.findByText('b')).toBeInTheDocument()
    const follow = () => screen.getByRole('button', { name: 'Follow' })
    expect(follow()).toHaveAttribute('aria-pressed', 'true')
    const box = screen.getByRole('log', { name: 'Records' })
    for (const key of ['ArrowUp', 'PageUp', 'Home']) {
      fireEvent.keyDown(box, { key })
      expect(follow()).toHaveAttribute('aria-pressed', 'false')
      await user.click(follow())
      expect(follow()).toHaveAttribute('aria-pressed', 'true')
    }
    fireEvent.pointerDown(box)
    expect(follow()).toHaveAttribute('aria-pressed', 'false')
  })

  it('leaves the scroll position alone on a re-render with no new lines while following', async () => {
    tall()
    const s = fakeStream({ data: 'a\nb\n' })
    serve({ rows: s })
    wrap(<OutputTab project="p" env="dev" record={run()} nodeId="src" />)
    expect(await screen.findByText('b')).toBeInTheDocument()
    const box = screen.getByRole('log', { name: 'Records' })
    expect(box.scrollTop).toBe(1e7)
    // A small move the scroll event of which has not come yet; then a poll
    // that brings nothing new re-renders the rows.
    box.scrollTop = 1e7 - 10
    const n = s.reads.length
    await waitFor(() => expect(s.reads.length).toBeGreaterThan(n), { timeout: 2500 })
    await act(() => new Promise((r) => setTimeout(r, 50)))
    expect(box.scrollTop).toBe(1e7 - 10)
    // New lines pin it to the bottom again.
    s.append('c\n')
    expect(await screen.findByText('c', undefined, { timeout: 2500 })).toBeInTheDocument()
    expect(box.scrollTop).toBe(1e7)
  })

  it('keeps following when the box grows taller and its scroll is clamped to the new bottom', async () => {
    tall()
    serve({ rows: fakeStream({ data: 'a\nb\n' }) })
    wrap(<OutputTab project="p" env="dev" record={run()} nodeId="src" />)
    expect(await screen.findByText('b')).toBeInTheDocument()
    const box = screen.getByRole('log', { name: 'Records' })
    expect(box.scrollTop).toBe(1e7)
    vi.spyOn(HTMLElement.prototype, 'clientHeight', 'get').mockReturnValue(800)
    await act(async () => {
      box.scrollTop = 1e7 - 800
      fireEvent.scroll(box)
    })
    expect(screen.getByRole('button', { name: 'Follow' })).toHaveAttribute('aria-pressed', 'true')
  })

  it('keeps following after a record is opened, Follow pressed again and the record closed', async () => {
    tall()
    serve({ rows: fakeStream({ data: '{"id":1}\n{"id":2}\n' }) })
    const user = userEvent.setup()
    wrap(<OutputTab project="p" env="dev" record={run()} nodeId="src" />)
    const table = await screen.findByRole('table')
    const follow = () => screen.getByRole('button', { name: 'Follow' })
    expect(follow()).toHaveAttribute('aria-pressed', 'true')
    const box = screen.getByRole('log', { name: 'Records' })
    await user.click(within(table).getAllByRole('row')[1])
    expect(screen.getByText('Record at byte 0')).toBeInTheDocument()
    expect(follow()).toHaveAttribute('aria-pressed', 'false')
    await user.click(follow())
    expect(follow()).toHaveAttribute('aria-pressed', 'true')
    await user.click(screen.getByRole('button', { name: 'Close record' }))
    // The pane under the rows is gone: the box grows and the browser
    // clamps its scroll to the new bottom.
    vi.spyOn(HTMLElement.prototype, 'clientHeight', 'get').mockReturnValue(800)
    await act(async () => {
      box.scrollTop = 1e7 - 800
      fireEvent.scroll(box)
    })
    expect(follow()).toHaveAttribute('aria-pressed', 'true')
  })

  it('reads on when a finger drags up at the bottom, where nothing scrolls', async () => {
    tall()
    const s = fakeStream({ data: text(3 * pageBytes), sealed: true })
    serve({ rows: s })
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    const box = await screen.findByRole('log', { name: 'Records' })
    await act(() => new Promise((r) => setTimeout(r, 50)))
    const n = s.reads.length
    box.scrollTop = 1e7 - 400
    fireEvent.touchStart(box, { touches: [{ clientY: 300 }] })
    fireEvent.touchMove(box, { touches: [{ clientY: 200 }] })
    await waitFor(() => expect(s.reads.length).toBeGreaterThan(n))
    expect(s.reads.at(-1)).toBeGreaterThan(0)
  })

  // boxOf gives the rows' box a fixed scroll height, below what the
  // virtualizer lays out, so that the row at the top of the view is known.
  const boxHeight = (h: number) => vi.spyOn(HTMLElement.prototype, 'scrollHeight', 'get').mockReturnValue(h)

  it('leaves the view where the browser put it when a wheel move up stops following', async () => {
    boxHeight(3000)
    const s = fakeStream({ data: text(300 * 40) })
    serve({ rows: s })
    wrap(<OutputTab project="p" env="dev" record={run()} nodeId="src" />)
    const box = await screen.findByRole('log', { name: 'Records' })
    await waitFor(() => expect(box.scrollTop).toBe(3000))
    const follow = screen.getByRole('button', { name: 'Follow' })
    expect(follow).toHaveAttribute('aria-pressed', 'true')
    // The browser has begun to scroll (smoothly: no scroll event yet) when
    // the wheel event is handled.
    box.scrollTop = 2960
    await act(async () => {
      fireEvent.wheel(box, { deltaY: -100 })
    })
    expect(follow).toHaveAttribute('aria-pressed', 'false')
    expect(box.scrollTop).toBe(2960)
    await act(async () => {
      box.scrollTop = 2700
      fireEvent.scroll(box)
    })
    await act(() => new Promise((r) => setTimeout(r, 50)))
    expect(box.scrollTop).toBe(2700)
  })

  it('keeps the row at the top in place when the scroll moved with no user input before lines come', async () => {
    boxHeight(100_000)
    const s = fakeStream({ data: text(3 * pageBytes), sealed: true })
    serve({ rows: s })
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    const box = await screen.findByRole('log', { name: 'Records' })
    await act(() => new Promise((r) => setTimeout(r, 50)))
    const release = s.hold()
    const n = s.reads.length
    // Near the bottom: the page after is asked, and held.
    await act(async () => {
      box.scrollTop = 99_500
      fireEvent.scroll(box)
    })
    await waitFor(() => expect(s.reads.length).toBeGreaterThan(n))
    await act(() => new Promise((r) => setTimeout(r, 50)))
    const base = box.scrollTop
    // The scroll moves with no wheel, key, touch or pointer (the
    // virtualizer's own correction, a clamp): not the user's move.
    box.scrollTop = base + 100
    const rows = screen.getAllByText(/^line /).length
    release()
    await waitFor(() => expect(s.reads.length).toBeGreaterThan(n))
    await act(() => new Promise((r) => setTimeout(r, 100)))
    expect(screen.getAllByText(/^line /).length).toBeGreaterThanOrEqual(rows)
    expect(box.scrollTop).toBe(base)
  })

  it('offers to jump to the latest when lines come below a view that stopped following, with no scroll', async () => {
    const height = boxHeight(3000)
    const s = fakeStream({ data: text(300 * 40) })
    serve({ rows: s })
    wrap(<OutputTab project="p" env="dev" record={run()} nodeId="src" />)
    const box = await screen.findByRole('log', { name: 'Records' })
    await waitFor(() => expect(box.scrollTop).toBe(3000))
    await act(async () => {
      fireEvent.wheel(box, { deltaY: -100 })
    })
    expect(screen.getByRole('button', { name: 'Follow' })).toHaveAttribute('aria-pressed', 'false')
    expect(screen.queryByRole('button', { name: 'Jump to latest' })).not.toBeInTheDocument()
    // Lines come below; the box grows, its scroll stays, no scroll event.
    height.mockReturnValue(3500)
    s.append('more 1\nmore 2\n')
    expect(await screen.findByRole('button', { name: 'Jump to latest' }, { timeout: 4000 })).toBeInTheDocument()
  }, 8000)

  it('reads the page before on Home even when the rows settle away from the top', async () => {
    tall()
    const data = text(3 * pageBytes)
    const s = fakeStream({ data, sealed: true })
    serve({ rows: s })
    const user = userEvent.setup()
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    await screen.findByRole('log', { name: 'Records' })
    await user.click(screen.getByRole('button', { name: 'End' }))
    const box = await screen.findByRole('log', { name: 'Records' })
    await act(() => new Promise((r) => setTimeout(r, 50)))
    const n = s.reads.length
    const end = Math.max(...s.reads)
    // Home: the key is handled before the browser moves; the browser goes
    // to the top, then rows above are measured and the view moves down.
    fireEvent.keyDown(box, { key: 'Home' })
    await act(async () => {
      box.scrollTop = 640
      fireEvent.scroll(box)
    })
    await waitFor(() => expect(s.reads.length).toBeGreaterThan(n))
    expect(s.reads.at(-1)).toBeLessThan(end)
  })

  it('moves the position slider a page per arrow key and a tenth per page key', async () => {
    tall()
    const data = text(20 * pageBytes)
    const s = fakeStream({ data, sealed: true })
    serve({ rows: s })
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    const slider = await screen.findByRole('slider', { name: 'Position in stream' })
    expect(slider).toHaveAttribute('step', String(pageBytes))
    const n = s.reads.length
    fireEvent.keyDown(slider, { key: 'PageDown' })
    fireEvent.keyUp(slider, { key: 'PageDown' })
    await waitFor(() => expect(s.reads.length).toBeGreaterThan(n))
    // A tenth of the stream on, less the byte before it (a jump reads from
    // there to find the first whole line).
    expect(s.reads[n]).toBe(Math.round(s.released / 10) - 1)
  })

  it('downloads the port as a file', async () => {
    serve({ rows: fakeStream({ data: 'one\n', sealed: true }) })
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    const link = screen.getByRole('link', { name: 'Download' })
    expect(new URL(link.getAttribute('href')!).pathname).toBe(`${base}/streams/src/rows/download`)
    expect(link).toHaveAttribute('download')
    expect(await screen.findByText('one')).toBeInTheDocument()
  })

  it('reads another port from its start when picked, forgetting the first', async () => {
    const errors = fakeStream({ data: 'e1\n', sealed: true })
    serve({ rows: fakeStream({ data: 'r1\n', sealed: true }), errors })
    const user = userEvent.setup()
    wrap(<OutputTab project="p" env="dev" record={finished()} nodeId="src" />)
    expect(await screen.findByText('r1')).toBeInTheDocument()
    await user.click(screen.getByRole('combobox', { name: 'Port' }))
    await user.click(await screen.findByRole('option', { name: 'errors' }))
    expect(await screen.findByText('e1')).toBeInTheDocument()
    expect(screen.queryByText('r1')).not.toBeInTheDocument()
    expect(errors.reads[0]).toBe(0)
  })

  it('says a node without output ports writes none', () => {
    mockFetch({})
    wrap(<OutputTab project="p" env="dev" record={run()} nodeId="work" />)
    expect(screen.getByText('This node has no output ports')).toBeInTheDocument()
  })
})

describe('LogsTab, history', () => {
  it('reads the newest attempt by default, page after page in order', async () => {
    const first = Array.from({ length: 500 }, (_, i) => line(i + 1, `line ${i + 1}`))
    const f = mockFetch({
      [`GET ${base}/logs?node=src&attempt=2&after=0&limit=500`]: { body: page(first) },
      [`GET ${base}/logs?node=src&attempt=2&after=500&limit=500`]: { body: page([line(501, 'line 501'), line(502, 'line 502')]) },
    })
    vi.spyOn(HTMLElement.prototype, 'clientHeight', 'get').mockReturnValue(400)
    vi.spyOn(HTMLElement.prototype, 'offsetHeight', 'get').mockReturnValue(20)
    const user = userEvent.setup()
    wrap(<LogsTab project="p" env="dev" record={run()} nodeId="src" />)
    expect(await screen.findByText('line 1')).toBeInTheDocument()
    expect(screen.getByRole('combobox', { name: 'Attempt' })).toHaveTextContent('Attempt 2')
    await user.click(screen.getByRole('button', { name: 'Load newer' }))
    const box = screen.getByRole('log')
    await act(async () => {
      box.scrollTop = 20 * 502
      fireEvent.scroll(box)
    })
    expect(await screen.findByText('line 502')).toBeInTheDocument()
    const texts = within(box)
      .getAllByText(/^line \d+$/)
      .map((e) => Number(e.textContent!.slice(5)))
    expect(texts).toEqual([...texts].sort((a, b) => a - b))
    expect(screen.queryByRole('button', { name: 'Load newer' })).not.toBeInTheDocument()
    expect(f.calls.every((c) => c.url.searchParams.get('attempt') !== '0')).toBe(true)
  })

  it('reads an older attempt when picked', async () => {
    const f = mockFetch({
      [`GET ${base}/logs?node=src&attempt=2&after=0&limit=500`]: { body: page([line(1, 'second try')]) },
      [`GET ${base}/logs?node=src&attempt=1&after=0&limit=500`]: { body: page([line(1, 'first try', { attempt: 1 })]) },
    })
    const user = userEvent.setup()
    wrap(<LogsTab project="p" env="dev" record={run()} nodeId="src" />)
    expect(await screen.findByText('second try')).toBeInTheDocument()
    await user.click(screen.getByRole('combobox', { name: 'Attempt' }))
    await user.click(await screen.findByRole('option', { name: 'Attempt 1' }))
    expect(await screen.findByText('first try')).toBeInTheDocument()
    expect(f.callsTo(`GET ${base}/logs?node=src&attempt=1&after=0&limit=500`)).toHaveLength(1)
  })

  it('never asks for attempt 0: a parallel node is read by slot, its attempt the server’s', async () => {
    const f = mockFetch({
      [`GET ${base}/logs?node=par&slot=0&after=0&limit=500`]: { body: page([line(1, 'slot zero')]) },
      [`GET ${base}/logs?node=par&slot=2&after=0&limit=500`]: { body: page([line(1, 'slot two')]) },
    })
    const user = userEvent.setup()
    wrap(<LogsTab project="p" env="dev" record={run()} nodeId="par" />)
    expect(await screen.findByText('slot zero')).toBeInTheDocument()
    expect(screen.queryByRole('combobox', { name: 'Attempt' })).not.toBeInTheDocument()
    await user.click(screen.getByRole('combobox', { name: 'Slot' }))
    await user.click(await screen.findByRole('option', { name: 'Slot 2' }))
    expect(await screen.findByText('slot two')).toBeInTheDocument()
    expect(f.calls.some((c) => c.url.searchParams.has('attempt'))).toBe(false)
    expect(FakeEventSource.instances).toHaveLength(0)
  })

  it('renders markup in a line as text, and cuts a 1 MiB line at 64 KiB with show more', async () => {
    const big = 'z'.repeat(1 << 20)
    mockFetch({ [`GET ${base}/logs?node=src&attempt=2&after=0&limit=500`]: { body: page([line(1, xss), line(2, big)]) } })
    const user = userEvent.setup()
    const { container } = wrap(<LogsTab project="p" env="dev" record={run()} nodeId="src" />)
    expect(await screen.findByText(xss)).toBeInTheDocument()
    expect(container.querySelector('img')).toBeNull()
    const cut = screen.getByText((t) => t.startsWith('zzz'))
    expect(cut.textContent).toHaveLength(maxLineChars)
    await user.click(screen.getByRole('button', { name: /show more/i }))
    expect(screen.getByText((t) => t.startsWith('zzz')).textContent).toHaveLength(1 << 20)
  })

  it('says when no line was recorded', async () => {
    mockFetch({ [`GET ${base}/logs?node=src&attempt=2&after=0&limit=500`]: { body: page([]) } })
    wrap(<LogsTab project="p" env="dev" record={run({ live: false, phase: 'succeeded' })} nodeId="src" />)
    expect(await screen.findByText('No log lines recorded')).toBeInTheDocument()
  })
})

describe('LogsTab, live', () => {
  it('follows a running node’s pod: appends lines, stops on end, closes on unmount', async () => {
    mockFetch({})
    const { unmount } = wrap(<LogsTab project="p" env="dev" record={run()} nodeId="work" />)
    const es = FakeEventSource.latest()
    const url = new URL(es.url)
    expect(url.pathname).toBe(`${base}/logs`)
    expect(Object.fromEntries(url.searchParams)).toEqual({ node: 'work', follow: '1', attempt: '1' })
    act(() => {
      es.send('line', 'hello')
      es.send('line', xss)
    })
    expect(await screen.findByText('hello')).toBeInTheDocument()
    expect(screen.getByText(xss)).toBeInTheDocument()
    expect(document.querySelector('img')).toBeNull()
    act(() => es.send('end', '{}'))
    expect(es.readyState).toBe(FakeEventSource.CLOSED)
    expect(await screen.findByText('The log ended.')).toBeInTheDocument()
    unmount()
    expect(FakeEventSource.instances).toHaveLength(1)
  })

  it('closes the stream on unmount', () => {
    mockFetch({})
    const { unmount } = wrap(<LogsTab project="p" env="dev" record={run()} nodeId="work" />)
    const es = FakeEventSource.latest()
    unmount()
    expect(es.readyState).toBe(FakeEventSource.CLOSED)
  })

  it('falls back to the log’s tail when the follow breaks, and follows again on request', async () => {
    const f = mockFetch({ [`GET ${base}/logs?node=work&attempt=1&tail=500`]: { body: 'tail one\ntail two\n' } })
    const user = userEvent.setup()
    wrap(<LogsTab project="p" env="dev" record={run()} nodeId="work" />)
    const es = FakeEventSource.latest()
    act(() => es.fail())
    expect(es.readyState).toBe(FakeEventSource.CLOSED)
    expect(await screen.findByText('tail two')).toBeInTheDocument()
    expect(f.calls[0].headers.get('Accept')).toBe('text/plain')
    expect(FakeEventSource.instances).toHaveLength(1)
    await user.click(screen.getByRole('button', { name: 'Follow again' }))
    expect(FakeEventSource.instances).toHaveLength(2)
    expect(FakeEventSource.latest().readyState).not.toBe(FakeEventSource.CLOSED)
  })
})

describe('MetricsTab', () => {
  function samples(list: Sample[]): Route {
    return { body: { node: 'src', attempt: 2, slot: '0', samples: list, next: list.at(-1)?.seq ?? 0 } }
  }
  const s = (seq: number, sec: number, mem: number, cpu: number): Sample => ({
    seq,
    ts: new Date(Date.UTC(2026, 11, 14, 10, 0, sec)).toISOString(),
    memCurrent: mem,
    memPeak: mem,
    memLimit: 512 << 20,
    cpuSeconds: cpu,
  })

  it('lists the node’s program metrics and charts memory and CPU from samples', async () => {
    mockFetch({ [`GET ${base}/samples`]: samples([s(1, 0, 100 << 20, 0), s(2, 10, 200 << 20, 5)]) })
    wrap(<MetricsTab project="p" env="dev" record={run()} nodeId="src" />)
    const metrics = screen.getByRole('table', { name: 'Program metrics' })
    expect(within(metrics).getByText('rows_written')).toBeInTheDocument()
    expect(within(metrics).getByText('1,200')).toBeInTheDocument()
    const mem = await screen.findByRole('img', { name: /Memory/ })
    expect(mem.querySelector('polyline')).not.toBeNull()
    expect(screen.getAllByText('200 MB').length).toBeGreaterThan(0)
    expect(screen.getByRole('img', { name: /CPU/ })).toHaveAccessibleName(/0\.5 cores/)
  })

  it('charts a single sample as one point', async () => {
    mockFetch({ [`GET ${base}/samples`]: samples([s(1, 0, 64 << 20, 1)]) })
    wrap(<MetricsTab project="p" env="dev" record={run()} nodeId="src" />)
    const mem = await screen.findByRole('img', { name: /Memory/ })
    expect(mem.querySelectorAll('circle')).toHaveLength(1)
    expect(screen.getByText(/two samples/)).toBeInTheDocument()
  })

  const gib = 1024 ** 3
  const g = (index: number, utilPercent: number, memUsed: number, memTotal = 15 * gib): GPUSample => ({ index, utilPercent, memUsed, memTotal })
  // The y of each point of a line, 0 at the top and 80 at the bottom.
  const ys = (line: Element) => line.getAttribute('points')!.split(' ').map((p) => Number(p.split(',')[1]))
  const xs = (line: Element) => line.getAttribute('points')!.split(' ').map((p) => Number(p.split(',')[0]))

  it('charts no GPU for samples without one', async () => {
    mockFetch({ [`GET ${base}/samples`]: samples([s(1, 0, 100 << 20, 0), s(2, 10, 200 << 20, 5)]) })
    wrap(<MetricsTab project="p" env="dev" record={run()} nodeId="src" />)
    await screen.findByRole('img', { name: /Memory/ })
    expect(screen.queryByText(/GPU/)).not.toBeInTheDocument()
    expect(screen.getAllByRole('img')).toHaveLength(2)
    expect(document.querySelector('[data-limit]')).toBeNull()
  })

  it('charts a GPU’s use on 0 to 100 % and its memory under its total', async () => {
    mockFetch({
      [`GET ${base}/samples`]: samples([
        { ...s(1, 0, 1, 0), gpus: [g(0, 50, 1.5 * gib)] },
        { ...s(2, 30, 1, 1), gpus: [g(0, 25, 3 * gib)] },
        s(3, 60, 1, 2), // the last sample of an attempt has no GPU reading
      ]),
    })
    wrap(<MetricsTab project="p" env="dev" record={run()} nodeId="src" />)
    const use = await screen.findByRole('img', { name: 'GPU: 25 % at the last sample, 50 % at most' })
    const mem = screen.getByRole('img', { name: 'GPU memory: 3.0 GB at the last sample, 3.0 GB at most' })
    expect(use.querySelectorAll('polyline')).toHaveLength(1)
    expect(ys(use.querySelector('polyline')!)).toEqual([40, 60])
    expect(xs(use.querySelector('polyline')!)).toEqual([0, 150])
    expect(use.querySelector('[data-limit]')).toBeNull()
    expect(within(use.closest('figure')!).getByText('100 %')).toBeInTheDocument()
    expect(ys(mem.querySelector('polyline')!)).toEqual([72, 64])
    expect(mem.querySelectorAll('[data-limit]')).toHaveLength(1)
    expect(mem.querySelector('[data-limit]')).toHaveAttribute('y1', '0.0')
    expect(within(mem.closest('figure')!).getByText('limit 15 GB')).toBeInTheDocument()
    expect(screen.queryByRole('list', { name: 'Legend' })).not.toBeInTheDocument()
  })

  it('draws a line per GPU, with a legend by index', async () => {
    mockFetch({
      [`GET ${base}/samples`]: samples([
        { ...s(1, 0, 1, 0), gpus: [g(0, 10, gib), g(1, 90, 2 * gib)] },
        { ...s(2, 30, 1, 1), gpus: [g(0, 20, gib), g(1, 80, 4 * gib)] },
      ]),
    })
    wrap(<MetricsTab project="p" env="dev" record={run()} nodeId="src" />)
    const use = await screen.findByRole('img', { name: 'GPU: GPU 0 20 %, GPU 1 80 % at the last sample, 90 % at most' })
    const lines = use.querySelectorAll('polyline')
    expect([...lines].map(ys)).toEqual([
      [72, 64],
      [8, 16],
    ])
    expect(lines[0].getAttribute('class')).not.toBe(lines[1].getAttribute('class'))
    const legends = screen.getAllByRole('list', { name: 'Legend' })
    expect(legends.map((l) => within(l).getAllByRole('listitem').map((li) => li.textContent))).toEqual([
      ['GPU 0 20 %', 'GPU 1 80 %'],
      ['GPU 0 1.0 GB', 'GPU 1 4.0 GB'],
    ])
    expect(document.querySelectorAll('[data-limit]')).toHaveLength(1)
  })

  it('charts only what a GPU reports', async () => {
    mockFetch({ [`GET ${base}/samples`]: samples([{ ...s(1, 0, 1, 0), gpus: [{ index: 0, memUsed: gib }] }]) })
    wrap(<MetricsTab project="p" env="dev" record={run()} nodeId="src" />)
    const mem = await screen.findByRole('img', { name: /^GPU memory: 1\.0 GB/ })
    expect(mem.querySelectorAll('circle')).toHaveLength(1)
    expect(mem.querySelector('[data-limit]')).toBeNull()
    expect(screen.queryByRole('img', { name: /^GPU:/ })).not.toBeInTheDocument()
  })

  it('shows the node’s times only when its record has them', async () => {
    mockFetch({ [`GET ${base}/samples`]: samples([]) })
    const facts = () => screen.getByRole('region', { name: 'Node status' })
    const { unmount } = wrap(<MetricsTab project="p" env="dev" record={run()} nodeId="src" />)
    expect(within(facts()).queryByText('Started')).not.toBeInTheDocument()
    expect(within(facts()).queryByText('Ended')).not.toBeInTheDocument()
    expect(within(facts()).queryByText('Duration')).not.toBeInTheDocument()
    unmount()
    const timed = run({
      nodes: [{ id: 'src', phase: 'succeeded', attempt: 1, restarts: 0, startedAt: '2026-12-14T10:00:00Z', endedAt: '2026-12-14T10:00:30Z' }],
    })
    wrap(<MetricsTab project="p" env="dev" record={timed} nodeId="src" />)
    expect(within(facts()).getByText('Started')).toBeInTheDocument()
    expect(within(facts()).getByText('Ended')).toBeInTheDocument()
    expect(within(facts()).getByText('30s')).toBeInTheDocument()
  })

  it('says when no sample was recorded', async () => {
    mockFetch({ [`GET ${base}/samples`]: samples([]) })
    wrap(<MetricsTab project="p" env="dev" record={run()} nodeId="work" />)
    expect(await screen.findByText('No resource samples recorded')).toBeInTheDocument()
    expect(screen.getByText('No program metrics')).toBeInTheDocument()
  })
})

describe('ConfigTab', () => {
  const schema = { type: 'object', properties: { path: { type: 'string', title: 'Path' }, limit: { type: 'integer', title: 'Limit' } } }
  const detail = (configSchema: unknown): RillDetail => ({
    name: 'csv',
    registry: 'pub',
    version: '1.2.0',
    image: 'reg.test/csv@sha256:9',
    installed: '2026-12-01T00:00:00Z',
    usedBy: [],
    descriptor: { name: 'csv', version: '1.2.0', category: 'source', configSchema },
  })
  // A run whose src node is the rill csv@1.2.0 with config.
  const rillRun = (config: unknown) => {
    const r = run()
    r.pipelineSpec!.nodes[0] = { id: 'src', rill: 'csv@1.2.0', outputs: ['rows'], ...(config === undefined ? {} : { config }) }
    r.resolved![0] = { ...r.resolved![0], rill: 'csv@1.2.0' }
    return r
  }
  const rillRoute = 'GET /api/rills/csv/1.2.0'
  const section = () => screen.getByRole('region', { name: 'Config' })

  it('draws the recorded config as a disabled form', async () => {
    mockFetch({ [rillRoute]: { body: detail(schema) } })
    wrap(<ConfigTab record={rillRun({ path: 'gs://b/x', limit: 5 })} nodeId="src" />)
    const path = (await screen.findByLabelText('Path')) as HTMLInputElement
    expect(path.value).toBe('gs://b/x')
    expect(path).toBeDisabled()
    expect(screen.getByLabelText('Limit')).toBeDisabled()
    for (const box of within(section()).queryAllByRole('textbox')) expect(box).toBeDisabled()
    for (const box of within(section()).queryAllByRole('spinbutton')) expect(box).toBeDisabled()
  })

  it('draws the form read-only for a run that has ended', async () => {
    mockFetch({ [rillRoute]: { body: detail(schema) } })
    wrap(<ConfigTab record={{ ...rillRun({ path: 'a' }), phase: 'cancelled', live: false, final: true }} nodeId="src" />)
    expect(await screen.findByLabelText('Path')).toBeDisabled()
  })

  it('switches to JSON', async () => {
    mockFetch({ [rillRoute]: { body: detail(schema) } })
    const user = userEvent.setup()
    wrap(<ConfigTab record={rillRun({ path: 'gs://b/x', limit: 5 })} nodeId="src" />)
    await screen.findByLabelText('Path')
    await user.click(within(section()).getByRole('button', { name: 'JSON' }))
    const v = (screen.getByLabelText('Config of src') as HTMLTextAreaElement).value
    expect(JSON.parse(v)).toEqual({ path: 'gs://b/x', limit: 5 })
  })

  it('keeps the resolved node with its config and resources under Resolved, as the server masked them', () => {
    mockFetch({})
    wrap(<ConfigTab record={run()} nodeId="src" />)
    const field = screen.getByLabelText('Configuration of src') as HTMLTextAreaElement
    expect(field.closest('details')).not.toBeNull()
    const got = JSON.parse(field.value) as Record<string, unknown>
    expect(got).toMatchObject({ image: 'reg.test/src@sha256:1', argv: ['/bin/src', '--fast'], config: { token: '***' }, resources: { limits: { memory: '512Mi' } } })
  })

  it('falls back to JSON with a note when the rill cannot be read', async () => {
    mockFetch({ [rillRoute]: { status: 404, body: { error: 'not found' } } })
    wrap(<ConfigTab record={rillRun({ path: 'a' })} nodeId="src" />)
    expect(await screen.findByText('Rill csv@1.2.0 is not installed, or cannot be read: its config is shown as JSON.')).toBeInTheDocument()
    expect(JSON.parse((screen.getByLabelText('Config of src') as HTMLTextAreaElement).value)).toEqual({ path: 'a' })
  })

  it('shows a config that is not an object as JSON', async () => {
    mockFetch({ [rillRoute]: { body: detail(schema) } })
    wrap(<ConfigTab record={rillRun('***')} nodeId="src" />)
    expect(await screen.findByLabelText('Config of src')).toBeInTheDocument()
    expect(screen.queryByText(/is not installed/)).not.toBeInTheDocument()
    expect(within(section()).queryByRole('button', { name: 'JSON' })).not.toBeInTheDocument()
  })

  it('shows the config of a rill without a schema as JSON', async () => {
    mockFetch({ [rillRoute]: { body: detail(undefined) } })
    wrap(<ConfigTab record={rillRun({ path: 'a' })} nodeId="src" />)
    expect(await screen.findByLabelText('Config of src')).toBeInTheDocument()
    expect(screen.queryByText(/is not installed/)).not.toBeInTheDocument()
  })

  it('asks for no rill for a custom image', () => {
    const calls = mockFetch({})
    wrap(<ConfigTab record={run()} nodeId="src" />)
    expect(JSON.parse((screen.getByLabelText('Config of src') as HTMLTextAreaElement).value)).toEqual({ url: 'https://x.test', token: '***' })
    expect(calls.calls).toHaveLength(0)
  })

  it('says No config when there is none and no schema', () => {
    mockFetch({})
    wrap(<ConfigTab record={run()} nodeId="work" />)
    expect(within(section()).getByText('No config')).toBeInTheDocument()
  })
})

describe('RunNodePanel', () => {
  const finished = (over: Partial<RunDetail> = {}) => run({ phase: 'succeeded', live: false, final: true, ...over })

  beforeEach(() => {
    // jsdom lays nothing out: these give the output's rows a view to fill.
    vi.spyOn(HTMLElement.prototype, 'clientHeight', 'get').mockReturnValue(400)
    vi.spyOn(HTMLElement.prototype, 'offsetHeight', 'get').mockReturnValue(20)
  })

  it('opens on Output for a node with ports, and closes', async () => {
    mockFetch({ [`GET ${base}/streams/src/rows/bytes`]: fakeStream({ data: 'r\n', sealed: true }).route })
    const onClose = vi.fn()
    const user = userEvent.setup()
    wrap(<RunNodePanel project="p" env="dev" record={finished()} nodeId="src" onClose={onClose} />)
    const panel = screen.getByRole('complementary', { name: 'Node src' })
    expect(within(panel).getByRole('tab', { name: /^Output/ })).toHaveAttribute('aria-selected', 'true')
    expect(await within(panel).findByText('r')).toBeInTheDocument()
    await user.click(within(panel).getByRole('tab', { name: 'Config' }))
    expect(within(panel).getByLabelText('Configuration of src')).toBeInTheDocument()
    await user.click(within(panel).getByRole('button', { name: 'Close' }))
    expect(onClose).toHaveBeenCalled()
  })

  it('opens on Logs for a node without ports', () => {
    mockFetch({})
    wrap(<RunNodePanel project="p" env="dev" record={run()} nodeId="work" onClose={() => {}} />)
    expect(screen.getByRole('tab', { name: 'Logs' })).toHaveAttribute('aria-selected', 'true')
  })

  it('shows on Output the bytes the node’s ports hold, none when they hold none', async () => {
    mockFetch({ [`GET ${base}/streams/src/rows/bytes`]: fakeStream({ data: 'r\n', sealed: true }).route })
    const { unmount } = wrap(<RunNodePanel project="p" env="dev" record={finished()} nodeId="src" onClose={() => {}} />)
    expect(screen.getByRole('tab', { name: /^Output/ })).toHaveTextContent('2.0 KB')
    expect(await screen.findByText('r')).toBeInTheDocument()
    unmount()
    const empty = finished({ nodes: [{ id: 'src', phase: 'succeeded', attempt: 1, restarts: 0, ports: [{ name: 'rows', bytes: 0 }] }] })
    wrap(<RunNodePanel project="p" env="dev" record={empty} nodeId="src" onClose={() => {}} />)
    expect(screen.getByRole('tab', { name: /^Output/ })).toHaveTextContent(/^Output$/)
    expect(await screen.findByText('r')).toBeInTheDocument()
  })

  it('shows the live released bytes on Output when the record carries them', async () => {
    mockFetch({ [`GET ${base}/streams/src/rows/bytes`]: fakeStream({ data: 'r\n', sealed: false }).route })
    const record = withLive(run(), { at: 1, nodes: { src: { ports: { rows: { durable: 9000, released: 5000, sealed: false } } } } })
    wrap(<RunNodePanel project="p" env="dev" record={record} nodeId="src" onClose={() => {}} />)
    expect(screen.getByRole('tab', { name: /^Output/ })).toHaveTextContent(formatBytes(5000))
    expect(await screen.findByText('r')).toBeInTheDocument()
  })

  describe('version in the header', () => {
    const pinned = 'ghcr.io/x/y:1.2@sha256:abcdef0123456789abcdef'
    const header = () => screen.getByRole('complementary', { name: 'Node work' }).firstElementChild as HTMLElement
    const panel = (resolved: RunDetail['resolved']) => {
      mockFetch({})
      wrap(<RunNodePanel project="p" env="dev" record={run({ resolved })} nodeId="work" onClose={() => {}} />)
    }

    it('names the rill and its version, the pinned image as its title', () => {
      panel([{ id: 'work', image: pinned, rill: 'mock@0.1.0' }])
      expect(within(header()).getByText('mock 0.1.0')).toHaveAttribute('title', pinned)
    })

    it('gives an image’s tag', () => {
      panel([{ id: 'work', image: pinned }])
      expect(within(header()).getByText('1.2')).toHaveAttribute('title', pinned)
    })

    it('gives the start of a digest when the image has no tag', () => {
      panel([{ id: 'work', image: 'ghcr.io/x/y@sha256:abcdef0123456789abcdef' }])
      expect(within(header()).getByText('abcdef012345')).toBeInTheDocument()
    })

    it('gives none without a resolved entry', () => {
      panel([])
      expect(header().querySelector('[title]:not(h2)')).toBeNull()
    })
  })
})
