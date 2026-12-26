import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { JsonView, pretty } from './JsonView'

describe('JsonView', () => {
  it('shows a value indented and read-only', () => {
    render(<JsonView label="Params" value={{ a: 1, b: ['x'] }} />)
    const view = screen.getByLabelText('Params')
    expect(view).toHaveAttribute('readonly')
    expect(view).toHaveValue('{\n  "a": 1,\n  "b": [\n    "x"\n  ]\n}')
  })

  it('re-indents a JSON string and leaves other text as it is', () => {
    expect(pretty('{"a":1}')).toBe('{\n  "a": 1\n}')
    expect(pretty('<b>not json</b>')).toBe('<b>not json</b>')
  })
})
