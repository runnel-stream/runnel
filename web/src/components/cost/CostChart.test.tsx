import { render, screen, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import type { CostAnswer } from '../../lib/types'
import { TooltipProvider } from '../ui/tooltip'
import { CostChart, fillOf } from './CostChart'

const b = (ts: string, amount: number) => ({ ts, amount, machineSeconds: 300, unpricedSeconds: 0 })

const answer: CostAnswer = {
  currency: 'USD',
  from: '2026-12-20T12:00:00Z',
  to: '2026-12-20T12:20:00Z',
  step: '5m',
  groupBy: 'pipeline',
  series: [
    { key: 'etl', buckets: [b('2026-12-20T12:00:00Z', 1), b('2026-12-20T12:10:00Z', 2)] },
    { key: 'overhead: idle', buckets: [b('2026-12-20T12:05:00Z', 0.25)] },
  ],
  gaps: [{ from: '2026-12-20T12:15:00Z', to: '2026-12-20T12:20:00Z' }],
  summary: { amount: 3.25, machineSeconds: 900, unpricedSeconds: 0, atLeast: false, today: 3.25, todayAtLeast: false, burnPerHour: 1, burnFrom: null, burnTo: null },
}

function show(a: CostAnswer) {
  return render(
    <TooltipProvider>
      <CostChart answer={a} label="Cost by pipeline" />
    </TooltipProvider>,
  )
}

describe('CostChart', () => {
  it('draws one stacked bar per bucket of the range, hidden from screen readers', () => {
    const { container } = show(answer)
    const svg = container.querySelector('svg[data-chart]')!
    expect(svg).toHaveAttribute('aria-hidden', 'true')
    expect(svg.querySelectorAll('[data-bucket]')).toHaveLength(4)
    // etl in two buckets, the idle overhead in one.
    expect(svg.querySelectorAll('rect[data-key="etl"]')).toHaveLength(2)
    expect(svg.querySelectorAll('rect[data-key="overhead: idle"]')).toHaveLength(1)
  })

  it('hatches the buckets that were not recorded, under the bars', () => {
    show(answer)
    const bands = screen.getAllByTitle('not recorded')
    expect(bands).toHaveLength(1)
    // The band lets the pointer through to the bars' own titles.
    expect(bands[0]).toHaveClass('pointer-events-none')
    expect(screen.queryByText('Some unrecorded periods are not shown.')).not.toBeInTheDocument()
  })

  it("says in a bar's title that its step was partly not recorded", () => {
    const { container } = show({ ...answer, gaps: [{ from: '2026-12-20T12:12:00Z', to: '2026-12-20T12:20:00Z' }] })
    const titles = [...container.querySelectorAll('[data-bucket] > title')].map((t) => t.textContent ?? '')
    expect(titles[2]).toMatch(/partly not recorded$/)
    expect(titles[3]).toMatch(/\nnot recorded$/)
    expect(titles[0]).not.toMatch(/recorded/)
  })

  it('keeps the colour of a key whatever its rank', () => {
    const swapped: CostAnswer = {
      ...answer,
      series: [{ key: 'other-pipe', buckets: [b('2026-12-20T12:00:00Z', 5)] }, ...answer.series],
    }
    const { container, unmount } = show(answer)
    const before = container.querySelector('rect[data-key="etl"]')!.getAttribute('class')
    unmount()
    const again = show(swapped)
    expect(again.container.querySelector('rect[data-key="etl"]')!.getAttribute('class')).toBe(before)
    expect(fillOf('etl')).toBe(before)
    expect(fillOf('overhead: idle')).toMatch(/slate/)
  })

  it('names the unrecorded periods to screen readers', () => {
    show(answer)
    const list = screen.getByRole('list', { name: 'Not recorded' })
    expect(within(list).getAllByRole('listitem')).toHaveLength(1)
    show({ ...answer, gapsTruncated: true })
    expect(screen.getAllByRole('list', { name: 'Not recorded' })[1]).toHaveTextContent('and more not listed')
  })

  it('says when some unrecorded periods are not shown', () => {
    show({ ...answer, gapsTruncated: true })
    expect(screen.getByText('Some unrecorded periods are not shown.')).toBeInTheDocument()
  })

  it('carries the numbers in a table for screen readers, at least where unpriced, and a legend of the keys', () => {
    const unpriced = { ...answer.series[0], buckets: [{ ...answer.series[0].buckets[0], unpricedSeconds: 60 }, answer.series[0].buckets[1]] }
    show({ ...answer, series: [unpriced, answer.series[1]] })
    const table = screen.getByRole('table', { name: 'Cost by pipeline' })
    const rows = within(table).getAllByRole('row')
    expect(rows.map((r) => r.textContent)).toEqual(['KeyAmountMachine-hours', 'etl≥ 3.00 USD0.17', 'overhead: idle0.2500 USD0.08'])
    const legend = screen.getByRole('list', { name: 'Legend' })
    expect(within(legend).getAllByRole('listitem').map((li) => li.textContent)).toEqual(['etl', 'overhead: idle'])
  })
})
