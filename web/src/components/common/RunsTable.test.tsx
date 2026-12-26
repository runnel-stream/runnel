import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router-dom'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { RunRow, RunStats } from '../../lib/types'
import { RunsTable, virtualRowThreshold } from './RunsTable'
import { StatTiles } from './StatTiles'

const row: RunRow = {
  uid: 'u/1',
  name: 'etl-1',
  project: 'p',
  environment: 'dev',
  pipeline: 'etl',
  phase: 'succeeded',
  message: '',
  summary: '',
  startedBy: { via: 'cli' },
  createdAt: null,
  startedAt: '2026-12-14T10:00:00Z',
  endedAt: '2026-12-14T10:03:12Z',
  nodes: 2,
  nodesDone: 2,
  bytes: 0,
  live: false,
}

function renderTable(props: Partial<Parameters<typeof RunsTable>[0]> = {}) {
  return render(
    <MemoryRouter>
      <RunsTable rows={[row]} {...props} />
    </MemoryRouter>,
  )
}

describe('RunsTable', () => {
  it('links each row to its run and shows the duration', () => {
    renderTable()
    expect(screen.getByRole('link', { name: 'etl-1' })).toHaveAttribute('href', '/projects/p/dev/runs/u%2F1')
    expect(screen.getByText('3m 12s')).toBeInTheDocument()
    expect(screen.queryByLabelText('Live')).not.toBeInTheDocument()
  })

  it('hides the pipeline column and shows the environment column on request', () => {
    renderTable({ showPipeline: false, showEnvironment: true })
    expect(screen.queryByRole('columnheader', { name: 'Pipeline' })).not.toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: 'Environment' })).toBeInTheDocument()
    expect(screen.getByText('p / dev')).toBeInTheDocument()
  })

  it('calls onOpen on a plain click instead of following the link', async () => {
    const onOpen = vi.fn()
    renderTable({ onOpen })
    await userEvent.click(screen.getByText('cli'))
    expect(onOpen).toHaveBeenCalledWith(row)
  })

  it('shows the schedule beside cron for a scheduled run', () => {
    renderTable({ rows: [{ ...row, startedBy: { via: 'cron', schedule: 'nightly' } }] })
    const name = screen.getByText('nightly')
    expect(name.tagName).toBe('SPAN')
    expect(name).toHaveClass('font-mono', 'text-muted-foreground')
    expect(name.previousElementSibling).toHaveTextContent(/^cron$/)
  })
})

describe('RunsTable, virtual', () => {
  const many = (n: number): RunRow[] => Array.from({ length: n }, (_, i) => ({ ...row, uid: `u${i}`, name: `etl-${i}` }))
  const bodyRows = () => screen.getAllByRole('row').filter((r) => r.querySelector('td a'))

  afterEach(() => {
    cleanup()
    vi.restoreAllMocks()
  })

  it('renders every row up to the threshold', () => {
    renderTable({ rows: many(virtualRowThreshold), virtual: true })
    expect(bodyRows()).toHaveLength(virtualRowThreshold)
  })

  // jsdom has no layout: the scroll box (clientHeight) and the rows
  // (offsetHeight, which the virtualiser measures) are given sizes, as the
  // library's testing guidance says.
  it('past the threshold renders only the rows in view, and more on scroll', async () => {
    vi.spyOn(HTMLElement.prototype, 'clientHeight', 'get').mockReturnValue(330)
    vi.spyOn(HTMLElement.prototype, 'clientWidth', 'get').mockReturnValue(1000)
    vi.spyOn(HTMLElement.prototype, 'offsetHeight', 'get').mockReturnValue(33)
    renderTable({ rows: many(300), virtual: true })

    expect(await screen.findByRole('link', { name: 'etl-0' })).toBeInTheDocument()
    const shown = bodyRows()
    expect(shown.length).toBeGreaterThan(0)
    expect(shown.length).toBeLessThan(60)
    expect(screen.queryByRole('link', { name: 'etl-299' })).not.toBeInTheDocument()

    const box = screen.getByRole('table').parentElement!
    await act(async () => {
      box.scrollTop = 33 * 290
      fireEvent.scroll(box)
    })
    expect(await screen.findByRole('link', { name: 'etl-299' })).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'etl-0' })).not.toBeInTheDocument()
  })
})

describe('StatTiles', () => {
  const stats: RunStats = {
    running: 0,
    pending: 0,
    succeeded: 3,
    failed: 1,
    cancelled: 0,
    last24h: 4,
    last7d: 4,
    perDay: [{ day: '2026-12-14', succeeded: 3, failed: 1, cancelled: 0 }],
  }

  it('draws a bar per day with its counts as the title', () => {
    const { container } = render(<StatTiles stats={stats} />)
    expect(screen.getByRole('img', { name: 'Finished runs per day' })).toBeInTheDocument()
    expect(container.querySelector('title')?.textContent).toBe('2026-12-14: 3 succeeded, 1 failed, 0 cancelled')
  })

  it('says when no run finished', () => {
    render(<StatTiles stats={{ ...stats, perDay: [{ day: '2026-12-14', succeeded: 0, failed: 0, cancelled: 0 }] }} />)
    expect(screen.getByText('No finished runs in this period.')).toBeInTheDocument()
  })
})
