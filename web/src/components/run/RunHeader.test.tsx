import { QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, render, screen } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { RunDetail } from '../../lib/types'
import { testQueryClient } from '../../test/render'
import { mockFetch } from '../../test/server'
import { TooltipProvider } from '../ui/tooltip'
import type { StepStatus } from '../canvas/StepNode'
import { RunHeader, startedByText } from './RunHeader'

function run(over: Partial<RunDetail> = {}): RunDetail {
  return {
    v: 1,
    uid: 'uid-1',
    name: 'etl-abc',
    namespace: 'p-dev',
    pipeline: 'etl',
    phase: 'running',
    summary: 'Imported 20 rows',
    startedBy: { via: 'queue', queue: 'jobs', item: 'item-7' },
    createdAt: '2026-12-14T09:59:58Z',
    startedAt: '2026-12-14T10:00:00Z',
    recordedAt: '2026-12-14T10:00:05Z',
    final: false,
    full: true,
    bytes: 0,
    live: true,
    ...over,
  }
}

function show(r: RunDetail, status: Record<string, StepStatus> = { a: { phase: 'running', attempt: 1, restarts: 0 }, b: { phase: 'succeeded', attempt: 1, restarts: 0 } }, pipelineExists = true) {
  return render(
    <QueryClientProvider client={testQueryClient()}>
      <MemoryRouter>
        <TooltipProvider>
          <RunHeader project="p" env="dev" record={r} status={status} pipelineExists={pipelineExists} />
        </TooltipProvider>
      </MemoryRouter>
    </QueryClientProvider>,
  )
}

// value is the text of the header's item labelled label.
function value(label: string): string {
  return screen.getByText(label).nextElementSibling?.textContent ?? ''
}

beforeEach(() => {
  mockFetch({})
  vi.useFakeTimers()
  vi.setSystemTime(new Date('2026-12-14T10:00:05Z'))
})

afterEach(() => {
  cleanup()
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('RunHeader', () => {
  it('shows the run\'s cost when the history has it, marked at least when part was unpriced', () => {
    show(run({ cost: { amount: 0.00076, machineSeconds: 100, unpricedSeconds: 10, atLeast: true, currency: 'USD' } }))
    expect(value('Cost')).toBe('≥ 0.0008 USD')
  })

  it('shows no cost when the run has none', () => {
    show(run())
    expect(screen.queryByText('Cost')).not.toBeInTheDocument()
  })

  it('ticks the duration while the run is live', () => {
    show(run())
    expect(value('Duration')).toBe('5s')
    act(() => vi.advanceTimersByTime(2000))
    expect(value('Duration')).toBe('7s')
  })

  it('keeps a finished run’s duration still', () => {
    show(run({ phase: 'succeeded', final: true, live: false, endedAt: '2026-12-14T10:00:03Z' }))
    expect(value('Duration')).toBe('3s')
    act(() => vi.advanceTimersByTime(5000))
    expect(value('Duration')).toBe('3s')
  })

  it('shows the summary, who started the run, its times and node counts', () => {
    show(run())
    expect(screen.getByText('Imported 20 rows')).toBeInTheDocument()
    expect(value('Started by')).toBe('queue jobs / item-7')
    expect(value('Created')).not.toBe('—')
    expect(value('Ended')).toBe('—')
    expect(screen.getByText('1/2 nodes done')).toBeInTheDocument()
    expect(screen.getByText('1 running')).toBeInTheDocument()
  })

  it('names the schedule that started a cron run', () => {
    expect(startedByText({ via: 'cron', schedule: 'nightly' })).toBe('cron nightly')
  })

  it('counts nodes backing off apart from running ones', () => {
    show(run(), { a: { phase: 'backoff', attempt: 2, restarts: 1 }, b: { phase: 'running', attempt: 1, restarts: 0 } })
    expect(screen.getByText('1 backing off')).toBeInTheDocument()
    expect(screen.getByText('1 running')).toBeInTheDocument()
  })

  it('keeps Back to pipeline when the pipeline cannot be read for another reason than 404', () => {
    // The pipeline GET is answered 599 (no mock): not a 404.
    show(run(), undefined, false)
    expect(screen.getByRole('link', { name: 'Back to pipeline' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Run again' })).not.toBeInTheDocument()
  })
})
