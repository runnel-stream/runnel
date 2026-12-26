import { render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { ChunkBoundary } from './CodeEditor'

function Broken(): never {
  throw new Error('chunk failed to load')
}

describe('ChunkBoundary', () => {
  it('shows its fallback, not the page error, when the editor chunk fails', () => {
    const spy = vi.spyOn(console, 'error').mockImplementation(() => {})
    render(
      <ChunkBoundary fallback={<textarea aria-label="Query" defaultValue="SELECT 1" />}>
        <Broken />
      </ChunkBoundary>,
    )
    expect(screen.getByRole('textbox', { name: 'Query' })).toHaveValue('SELECT 1')
    spy.mockRestore()
  })
})
