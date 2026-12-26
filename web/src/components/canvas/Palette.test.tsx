import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it, vi } from 'vitest'
import type { RillSummary } from '../../lib/types'
import { Palette } from './Palette'

function rill(name: string, category: string, title: string, description: string, versions = ['1.0.0']): RillSummary {
  return {
    name,
    registry: 'main',
    title,
    description,
    category,
    versions,
    needs: [],
    network: false,
    ports: versions.map((version) => ({ version, input: null, outputs: [], dynamicOutputs: false, hasConfigSchema: false })),
  }
}

const rills: RillSummary[] = [
  rill('http', 'source', 'HTTP fetch', 'Reads a URL', ['1.0.0', '1.1.0', '1.2.0']),
  rill('csv', 'transform', 'CSV to rows', 'Parses comma separated text'),
  rill('bq', 'sink', 'BigQuery load', 'Writes rows to a table'),
  rill('gcs', 'source', 'Cloud Storage', 'Lists objects in a bucket'),
]

function setup(over: Partial<Parameters<typeof Palette>[0]> = {}) {
  const onPick = vi.fn()
  const onOpenChange = vi.fn()
  const onRetry = vi.fn()
  render(<Palette open onOpenChange={onOpenChange} rills={rills} loading={false} onPick={onPick} onRetry={onRetry} {...over} />)
  return { onPick, onOpenChange, onRetry, user: userEvent.setup() }
}

function names(group: HTMLElement) {
  return within(group)
    .getAllByRole('option')
    .map((o) => o.getAttribute('data-name'))
}

describe('Palette', () => {
  it('lists rills grouped by category with title and description, and a custom image', () => {
    setup()
    const sources = screen.getByRole('group', { name: 'Sources' })
    expect(names(sources)).toEqual(['http', 'gcs'])
    expect(within(sources).getByText('HTTP fetch')).toBeInTheDocument()
    expect(within(sources).getByText('Reads a URL')).toBeInTheDocument()
    expect(names(screen.getByRole('group', { name: 'Transforms' }))).toEqual(['csv'])
    expect(names(screen.getByRole('group', { name: 'Sinks' }))).toEqual(['bq'])
    expect(screen.getByRole('option', { name: /Custom image/ })).toBeInTheDocument()
    // Groups come in the order source, transform, sink.
    const groups = screen.getAllByRole('group').map((g) => g.getAttribute('aria-label'))
    expect(groups.slice(0, 3)).toEqual(['Sources', 'Transforms', 'Sinks'])
  })

  it('filters by name, title and description, and keeps offering a custom image', async () => {
    const { user } = setup()
    const search = screen.getByRole('combobox', { name: 'Search rills' })
    await user.type(search, 'bucket')
    expect(screen.getAllByRole('option').map((o) => o.getAttribute('data-name'))).toEqual(['gcs', 'custom'])
    await user.clear(search)
    await user.type(search, 'csv')
    expect(screen.getAllByRole('option').map((o) => o.getAttribute('data-name'))).toEqual(['csv', 'custom'])
    await user.clear(search)
    await user.type(search, 'bigquery')
    expect(screen.getAllByRole('option').map((o) => o.getAttribute('data-name'))).toEqual(['bq', 'custom'])
    await user.clear(search)
    await user.type(search, 'nothing like it')
    expect(screen.getByText('No rill matches “nothing like it”.')).toBeInTheDocument()
    expect(screen.getByRole('option', { name: /Custom image/ })).toBeInTheDocument()
  })

  it('picks a rill at its newest version, and a custom image', async () => {
    const { user, onPick, onOpenChange } = setup()
    await user.click(screen.getByRole('option', { name: /HTTP fetch/ }))
    expect(onPick).toHaveBeenCalledWith({ rill: 'http@1.2.0' })
    expect(onOpenChange).toHaveBeenCalledWith(false)
  })

  it('asks for the image of a custom image, trimmed, and adds it on Enter', async () => {
    const { user, onPick, onOpenChange } = setup()
    await user.click(screen.getByRole('option', { name: /Custom image/ }))
    const field = screen.getByLabelText('Image reference')
    expect(field).toHaveFocus()
    expect(field).toHaveAttribute('autocomplete', 'off')
    expect(field).toBeRequired()
    // Nothing is added without a reference.
    await user.keyboard('   {Enter}')
    expect(onPick).not.toHaveBeenCalled()
    expect(screen.getByRole('button', { name: 'Add' })).toBeDisabled()
    await user.type(field, 'ghcr.io/acme/load:1.2 {Enter}')
    expect(onPick).toHaveBeenCalledWith({ image: 'ghcr.io/acme/load:1.2' })
    expect(onOpenChange).toHaveBeenCalledWith(false)
  })

  it('reaches the custom image with the keyboard and goes back to the list', async () => {
    const { user, onPick } = setup()
    await user.keyboard('{ArrowDown}{ArrowDown}{ArrowDown}{ArrowDown}{Enter}')
    expect(onPick).not.toHaveBeenCalled()
    await user.click(screen.getByRole('button', { name: 'Back to the list' }))
    expect(screen.getByRole('combobox', { name: 'Search rills' })).toBeInTheDocument()
  })

  it('moves with the arrows, picks with Enter and closes with Escape', async () => {
    const { user, onPick, onOpenChange } = setup()
    const search = screen.getByRole('combobox', { name: 'Search rills' })
    expect(search).toHaveFocus()
    // The first option is active at the start.
    expect(screen.getByRole('option', { name: /HTTP fetch/ })).toHaveAttribute('aria-selected', 'true')
    await user.keyboard('{ArrowDown}{ArrowDown}')
    const csv = screen.getByRole('option', { name: /CSV to rows/ })
    expect(csv).toHaveAttribute('aria-selected', 'true')
    expect(search).toHaveAttribute('aria-activedescendant', csv.id)
    await user.keyboard('{ArrowUp}')
    expect(screen.getByRole('option', { name: /Cloud Storage/ })).toHaveAttribute('aria-selected', 'true')
    await user.keyboard('{Enter}')
    expect(onPick).toHaveBeenCalledWith({ rill: 'gcs@1.0.0' })
    await user.keyboard('{Escape}')
    expect(onOpenChange).toHaveBeenCalledWith(false)
  })

  it('says when no rill is installed, and still offers a custom image', () => {
    setup({ rills: [] })
    expect(screen.getByText('No rills are installed.')).toBeInTheDocument()
    expect(screen.getByRole('option', { name: /Custom image/ })).toBeInTheDocument()
  })

  it('says when the rills cannot be read, with a retry', async () => {
    const { user, onRetry } = setup({ rills: undefined, error: new Error('apiserver down') })
    expect(screen.getByText(/apiserver down/)).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Retry' }))
    expect(onRetry).toHaveBeenCalled()
    expect(screen.getByRole('option', { name: /Custom image/ })).toBeInTheDocument()
  })

  it('says while the rills load', () => {
    setup({ rills: undefined, loading: true })
    expect(screen.getByText('Loading rills…')).toBeInTheDocument()
  })
})
