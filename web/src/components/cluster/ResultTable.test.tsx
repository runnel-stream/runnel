import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it } from 'vitest'
import type { QueryResult } from '../../lib/types'
import { ResultTable } from './ResultTable'

afterEach(cleanup)

const two: QueryResult = {
  columns: [
    { name: 'uid', type: 'VARCHAR' },
    { name: 'message', type: 'VARCHAR' },
    { name: 'v', type: 'BIGINT' },
  ],
  rows: [
    ['u1', null, 3],
    ['u2', '', 4],
  ],
  truncated: false,
}

// bodyRows are the rendered rows of the table's body.
function bodyRows() {
  const [, body] = screen.getAllByRole('rowgroup')
  return within(body).getAllByRole('row')
}

describe('ResultTable', () => {
  it('shows the columns with their types and the rows', () => {
    render(<ResultTable result={two} />)
    expect(screen.getByRole('columnheader', { name: /uid\s*VARCHAR/ })).toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: /v\s*BIGINT/ })).toBeInTheDocument()
    expect(screen.getByText('2 rows')).toBeInTheDocument()
    expect(within(bodyRows()[0]).getByText('u1')).toBeInTheDocument()
    expect(within(bodyRows()[1]).getByText('4')).toHaveClass('text-right')
  })

  it('shows null differently from an empty string', () => {
    render(<ResultTable result={two} />)
    const nullCell = within(bodyRows()[0]).getAllByRole('cell')[1]
    const emptyCell = within(bodyRows()[1]).getAllByRole('cell')[1]
    expect(nullCell).toHaveTextContent('null')
    expect(within(nullCell).getByText('null')).toHaveClass('italic')
    expect(emptyCell).toHaveTextContent(/^$/)
    expect(emptyCell.querySelector('.italic')).toBeNull()
  })

  it('pages a 10,000-row result 500 at a time and renders at most 500 rows', async () => {
    const user = userEvent.setup()
    const big: QueryResult = {
      columns: [
        { name: 'n', type: 'BIGINT' },
        { name: 'doc', type: 'VARCHAR' },
      ],
      rows: Array.from({ length: 10000 }, (_, i) => [i, JSON.stringify({ i, pad: 'x'.repeat(2000) })]),
      truncated: false,
    }
    const { container } = render(<ResultTable result={big} />)
    // Buttons found by their text: a role query over 500 rows is slow in
    // jsdom.
    const button = (label: string) => screen.getByText(label).closest('button') as HTMLButtonElement
    const firstCell = () => container.querySelector('tbody tr td')
    expect(screen.getByText('10000 rows')).toBeInTheDocument()
    expect(screen.getByText('rows 1–500 of 10000')).toBeInTheDocument()
    expect(container.querySelectorAll('tbody tr')).toHaveLength(500)
    expect(button('Previous')).toBeDisabled()
    await user.click(button('Next'))
    expect(screen.getByText('rows 501–1000 of 10000')).toBeInTheDocument()
    expect(container.querySelectorAll('tbody tr')).toHaveLength(500)
    expect(firstCell()).toHaveTextContent('500')
    for (let i = 0; i < 18; i++) fireEvent.click(button('Next'))
    expect(screen.getByText('rows 9501–10000 of 10000')).toBeInTheDocument()
    expect(button('Next')).toBeDisabled()
    expect(container.querySelectorAll('tbody tr')).toHaveLength(500)
    expect(firstCell()).toHaveTextContent('9500')
    await user.click(button('Previous'))
    expect(screen.getByText('rows 9001–9500 of 10000')).toBeInTheDocument()
  }, 30_000) // 10,000 rows take seconds on a small CI machine

  it('says the result was cut when truncated is true', () => {
    const { rerender } = render(<ResultTable result={two} />)
    expect(screen.queryByText(/The result was cut/)).not.toBeInTheDocument()
    rerender(<ResultTable result={{ ...two, truncated: true }} />)
    expect(screen.getByText('The result was cut: more rows matched than can be shown. Narrow the query.')).toBeInTheDocument()
  })

  it('says No rows for an empty result', () => {
    render(<ResultTable result={{ ...two, rows: [] }} />)
    expect(screen.getByText('No rows.')).toBeInTheDocument()
  })

  it('renders a cell that looks like HTML as text', async () => {
    const user = userEvent.setup()
    const html = '<img src=x onerror="alert(1)"><b>bold</b>'
    const long = `<script>alert(2)</script>${'y'.repeat(200)}`
    const { container } = render(
      <ResultTable result={{ columns: [{ name: 'a', type: 'VARCHAR' }, { name: 'b', type: 'VARCHAR' }], rows: [[html, long]], truncated: false }} />,
    )
    expect(screen.getByText(html)).toBeInTheDocument()
    expect(container.querySelector('img, b, script')).toBeNull()
    // The full value of a long cell opens in a dialog, still as text.
    await user.click(screen.getByRole('button', { name: /Show the full value of b/ }))
    const dialog = await screen.findByRole('dialog')
    expect(within(dialog).getByText(long)).toBeInTheDocument()
    expect(document.querySelector('img, b, script')).toBeNull()
  })

  it('opens a long JSON cell pretty-printed', async () => {
    const user = userEvent.setup()
    const doc = { params: { region: 'eu', tries: 3 }, pad: 'z'.repeat(120) }
    render(<ResultTable result={{ columns: [{ name: 's', type: 'STRUCT(params STRUCT, pad VARCHAR)' }], rows: [[doc]], truncated: false }} />)
    await user.click(screen.getByRole('button', { name: /Show the full value of s/ }))
    const dialog = await screen.findByRole('dialog')
    expect(within(dialog).getByRole('textbox')).toHaveValue(JSON.stringify(doc, null, 2))
  })
})
