import { cleanup, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { schemaSQL } from '../../lib/sqlResult'
import type { QueryResult } from '../../lib/types'
import { renderApp } from '../../test/render'
import { FakeEventSource, mockFetch, type MockAnswer, type MockRequest } from '../../test/server'

const schema: QueryResult = {
  columns: [
    { name: 'table_name', type: 'VARCHAR' },
    { name: 'column_name', type: 'VARCHAR' },
    { name: 'data_type', type: 'VARCHAR' },
  ],
  rows: [
    ['mints', 'ts', 'TIMESTAMP_NS'],
    ['mints', 'credential', 'VARCHAR'],
    ['run_records', 'uid', 'VARCHAR'],
    ['run_records', 'recordedAt', 'TIMESTAMP_NS'],
    ['runs', 'uid', 'VARCHAR'],
    ['runs', 'phase', 'VARCHAR'],
  ],
  truncated: false,
}

const phases: QueryResult = {
  columns: [
    { name: 'phase', type: 'VARCHAR' },
    { name: 'n', type: 'BIGINT' },
  ],
  rows: [
    ['failed', 2],
    ['succeeded', 7],
  ],
  truncated: false,
}

type Answer = (sql: string) => MockAnswer | Promise<MockAnswer>

// routes answers the schema query with schemaAnswer and any other query
// with userAnswer.
function routes(userAnswer: Answer, schemaAnswer: MockAnswer | Promise<MockAnswer> = { body: schema }) {
  return mockFetch({
    'GET /api/ping': { body: { version: 'v1' } },
    'GET /api/projects': { body: [] },
    'POST /api/history/query': (req: MockRequest) => {
      const { sql } = JSON.parse(req.body ?? '{}') as { sql: string }
      return sql === schemaSQL ? schemaAnswer : userAnswer(sql)
    },
  })
}

// userQueries are the bodies of the queries other than the schema query.
function userQueries(m: ReturnType<typeof mockFetch>) {
  return m.callsTo('POST /api/history/query').map((c) => c.body).filter((b) => b !== JSON.stringify({ sql: schemaSQL }))
}

async function editor() {
  return screen.findByRole('textbox', { name: 'SQL' })
}

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('History', () => {
  it('lists the views with their columns from the schema query', async () => {
    const user = userEvent.setup()
    let release!: () => void
    routes(() => ({ body: phases }), new Promise<MockAnswer>((r) => (release = () => r({ body: schema }))))
    renderApp('/cluster/history')
    const views = await screen.findByRole('region', { name: 'Views' })
    expect(within(views).getByText('Loading views…')).toBeInTheDocument()
    release()
    const names = await within(views).findAllByRole('button', { name: /^(runs|run_records|mints)$/ })
    expect(names.map((b) => b.textContent)).toEqual(['runs', 'run_records', 'mints'])
    await user.click(within(views).getByRole('button', { name: 'Columns of runs' }))
    expect(within(views).getByText('uid VARCHAR')).toBeInTheDocument()
    expect(within(views).getByText('phase VARCHAR')).toBeInTheDocument()
    await user.click(within(views).getByRole('button', { name: 'Columns of mints' }))
    expect(within(views).getByText('credential VARCHAR')).toBeInTheDocument()

    // A view name fills an empty editor with a query of it, and is put at
    // the cursor of a non-empty one.
    await user.click(within(views).getByRole('button', { name: 'runs' }))
    const box = await editor()
    expect(box).toHaveValue('SELECT * FROM runs LIMIT 100')
    await user.clear(box)
    await user.type(box, 'SELECT * FROM ')
    await user.click(within(views).getByRole('button', { name: 'mints' }))
    expect(box).toHaveValue('SELECT * FROM mints')
  })

  it('runs the typed SQL as {sql} and shows columns with types and rows', async () => {
    const user = userEvent.setup()
    const m = routes((sql) => (sql === 'SELECT 1 AS one' ? { body: { columns: [{ name: 'one', type: 'INTEGER' }], rows: [[1]], truncated: false } } : { body: phases }))
    renderApp('/cluster/history')
    expect(await screen.findByText('Read-only: one SELECT per query, 10 s, 10,000 rows.')).toBeInTheDocument()
    await user.type(await editor(), 'SELECT phase, count(*) AS n FROM runs GROUP BY phase')
    await user.click(screen.getByRole('button', { name: 'Run' }))
    expect(await screen.findByRole('columnheader', { name: /phase\s*VARCHAR/ })).toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: /n\s*BIGINT/ })).toBeInTheDocument()
    expect(screen.getByText('succeeded')).toBeInTheDocument()
    expect(screen.getByText('7')).toBeInTheDocument()
    expect(screen.getByText('2 rows')).toBeInTheDocument()
    expect(userQueries(m)).toEqual([JSON.stringify({ sql: 'SELECT phase, count(*) AS n FROM runs GROUP BY phase' })])

    // A new run replaces the old result.
    await user.clear(await editor())
    await user.type(await editor(), 'SELECT 1 AS one')
    await user.click(screen.getByRole('button', { name: 'Run' }))
    expect(await screen.findByRole('columnheader', { name: /one\s*INTEGER/ })).toBeInTheDocument()
    expect(screen.queryByText('succeeded')).not.toBeInTheDocument()
    expect(screen.getByText('1 row')).toBeInTheDocument()
  })

  it('Ctrl+Enter runs the query', async () => {
    const user = userEvent.setup()
    const m = routes(() => ({ body: phases }))
    renderApp('/cluster/history')
    const box = await editor()
    await user.type(box, 'SELECT 1')
    await user.keyboard('{Control>}{Enter}{/Control}')
    expect(await screen.findByText('succeeded')).toBeInTheDocument()
    expect(userQueries(m)).toEqual([JSON.stringify({ sql: 'SELECT 1' })])
    expect(box).toHaveValue('SELECT 1')
  })

  it("shows a refused query's text and keeps the SQL", async () => {
    const user = userEvent.setup()
    routes(() => ({ status: 400, body: { error: 'refused: one statement only' } }))
    renderApp('/cluster/history')
    const box = await editor()
    await user.type(box, 'SELECT 1; SELECT 2')
    await user.click(screen.getByRole('button', { name: 'Run' }))
    const alert = await screen.findByText('refused: one statement only')
    expect(alert.closest('[role="alert"]')).not.toBeNull()
    expect(alert).toHaveClass('font-mono', 'whitespace-pre-wrap')
    expect(box).toHaveValue('SELECT 1; SELECT 2')
    expect(screen.queryByRole('button', { name: 'Run again' })).not.toBeInTheDocument()
  })

  it('offers Run again on a timeout', async () => {
    const user = userEvent.setup()
    let n = 0
    const m = routes(() => (++n === 1 ? { status: 504, body: { error: 'the query timed out after 10s and was interrupted' } } : { body: phases }))
    renderApp('/cluster/history')
    await user.type(await editor(), 'SELECT * FROM run_records')
    await user.click(screen.getByRole('button', { name: 'Run' }))
    expect(await screen.findByText('the query timed out after 10s and was interrupted')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Run again' }))
    expect(await screen.findByText('succeeded')).toBeInTheDocument()
    expect(screen.queryByText(/timed out/)).not.toBeInTheDocument()
    expect(userQueries(m)).toEqual([JSON.stringify({ sql: 'SELECT * FROM run_records' }), JSON.stringify({ sql: 'SELECT * FROM run_records' })])
  })

  it('replaces the tab with the not-configured state on that 503', async () => {
    routes(() => ({ body: phases }), { status: 503, body: { error: 'this console has no run history configured' } })
    renderApp('/cluster/history')
    expect(await screen.findByText('Run history is not configured for this install.')).toBeInTheDocument()
    expect(screen.queryByRole('textbox', { name: 'SQL' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Run' })).not.toBeInTheDocument()
  })

  it('Cancel aborts the running query', async () => {
    const user = userEvent.setup()
    routes(() => new Promise<MockAnswer>(() => {}))
    renderApp('/cluster/history')
    await user.type(await editor(), 'SELECT * FROM runs')
    await user.click(screen.getByRole('button', { name: 'Run' }))
    expect(await screen.findByRole('button', { name: 'Run' })).toHaveAttribute('aria-busy', 'true')
    await user.click(screen.getByRole('button', { name: 'Cancel' }))
    const call = vi.mocked(fetch).mock.calls.find(([, init]) => init?.body === JSON.stringify({ sql: 'SELECT * FROM runs' }))
    expect(call?.[1]?.signal?.aborted).toBe(true)
    expect(screen.queryByRole('button', { name: 'Cancel' })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Run' })).not.toHaveAttribute('aria-busy', 'true')
    expect(await editor()).toHaveValue('SELECT * FROM runs')
  })

  it('a second run while the first is in flight shows only the second result, even when the first answers later', async () => {
    const user = userEvent.setup()
    const answers: Record<string, (a: MockAnswer) => void> = {}
    const m = routes((sql) => new Promise<MockAnswer>((r) => (answers[sql] = r)))
    renderApp('/cluster/history')
    const box = await editor()
    await user.type(box, 'SELECT 1')
    await user.click(screen.getByRole('button', { name: 'Run' }))
    expect(await screen.findByRole('button', { name: 'Run' })).toHaveAttribute('aria-busy', 'true')
    // The Run button is busy; Ctrl+Enter starts the second run.
    await user.type(box, '0')
    await user.keyboard('{Control>}{Enter}{/Control}')
    expect(userQueries(m)).toEqual([JSON.stringify({ sql: 'SELECT 1' }), JSON.stringify({ sql: 'SELECT 10' })])

    // The first answers while the second is still running: not shown.
    answers['SELECT 1']({ body: { columns: [{ name: 'first', type: 'INTEGER' }], rows: [[1]], truncated: false } })
    await new Promise((r) => setTimeout(r, 20))
    expect(screen.queryByRole('columnheader', { name: /first/ })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Run' })).toHaveAttribute('aria-busy', 'true')

    answers['SELECT 10']({ body: { columns: [{ name: 'second', type: 'INTEGER' }], rows: [[10]], truncated: false } })
    expect(await screen.findByRole('columnheader', { name: /second\s*INTEGER/ })).toBeInTheDocument()
    expect(screen.queryByRole('columnheader', { name: /first/ })).not.toBeInTheDocument()
  })

  it('Cancel shows no error when the request is rejected as aborted', async () => {
    const user = userEvent.setup()
    let reject!: (e: unknown) => void
    routes(() => new Promise<MockAnswer>((_, r) => (reject = r)))
    renderApp('/cluster/history')
    await user.type(await editor(), 'SELECT * FROM runs')
    await user.click(screen.getByRole('button', { name: 'Run' }))
    expect(await screen.findByRole('button', { name: 'Run' })).toHaveAttribute('aria-busy', 'true')
    await user.click(screen.getByRole('button', { name: 'Cancel' }))
    reject(new DOMException('The operation was aborted.', 'AbortError'))
    await new Promise((r) => setTimeout(r, 20))
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(screen.queryByText(/aborted/i)).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Run' })).not.toHaveAttribute('aria-busy', 'true')
  })

  it('a failed views list leaves the editor usable', async () => {
    const user = userEvent.setup()
    let schemaFails = true
    mockFetch({
      'GET /api/ping': { body: { version: 'v1' } },
      'GET /api/projects': { body: [] },
      'POST /api/history/query': (req: MockRequest) => {
        const { sql } = JSON.parse(req.body ?? '{}') as { sql: string }
        if (sql !== schemaSQL) return { body: phases }
        return schemaFails ? { status: 503, body: { error: 'the first sync of the history is not done' } } : { body: schema }
      },
    })
    renderApp('/cluster/history')
    const views = await screen.findByRole('region', { name: 'Views' })
    expect(await within(views).findByText('the first sync of the history is not done')).toBeInTheDocument()
    await user.type(await editor(), 'SELECT 1')
    await user.click(screen.getByRole('button', { name: 'Run' }))
    expect(await screen.findByText('succeeded')).toBeInTheDocument()
    schemaFails = false
    await user.click(within(views).getByRole('button', { name: 'Retry' }))
    expect(await within(views).findByRole('button', { name: 'runs' })).toBeInTheDocument()
  })
})
