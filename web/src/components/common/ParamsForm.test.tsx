import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { useState, type FormEvent } from 'react'
import { describe, expect, it, vi } from 'vitest'
import { draftOf, holdsMasked, ParamsForm, paramsOf, rebaseDraft, type ParamsDraft, type ParamsErrors } from './ParamsForm'

const schema = {
  type: 'object',
  required: ['source', 'count'],
  properties: {
    source: { type: 'string', title: 'Source bucket', description: 'Where the files are read from.' },
    count: { type: 'integer', default: 10 },
    ratio: { type: 'number' },
    dryRun: { type: 'boolean', title: 'Dry run', default: true },
    mode: { type: 'string', enum: ['fast', 'full'], default: 'fast' },
    token: { type: 'string', 'x-sensitive': true, default: 'never-shown' },
    filter: { type: 'object', title: 'Filter' },
  },
}

// Harness is a form around ParamsForm that submits what paramsOf makes of
// the draft, or shows its errors.
function Harness({ schema, onSubmit }: { schema: unknown; onSubmit: (params: Record<string, unknown> | undefined) => void }) {
  const [draft, setDraft] = useState<ParamsDraft>(() => draftOf(schema))
  const [errors, setErrors] = useState<ParamsErrors>({})
  const submit = (e: FormEvent) => {
    e.preventDefault()
    const r = paramsOf(schema, draft)
    setErrors(r.errors)
    if (Object.keys(r.errors).length === 0) onSubmit(r.params)
  }
  return (
    <form onSubmit={submit}>
      <ParamsForm schema={schema} value={draft} onChange={setDraft} errors={errors} />
      <button type="submit">Go</button>
    </form>
  )
}

describe('ParamsForm', () => {
  it('draws a field of each kind, with titles, descriptions and defaults', () => {
    render(<Harness schema={schema} onSubmit={() => {}} />)
    const source = screen.getByLabelText(/Source bucket/)
    expect(source).toHaveAttribute('type', 'text')
    expect(source).toHaveAccessibleDescription('Where the files are read from.')
    expect(screen.getByLabelText(/count/)).toHaveValue('10')
    expect(screen.getByLabelText('ratio')).toHaveValue('')
    expect(screen.getByRole('switch', { name: 'Dry run' })).toBeChecked()
    expect(screen.getByRole('combobox', { name: 'mode' })).toHaveTextContent('fast')
    expect(screen.getByLabelText('Filter').tagName).toBe('TEXTAREA')
  })

  it('makes a sensitive property a password input that is never prefilled', () => {
    render(<Harness schema={schema} onSubmit={() => {}} />)
    const token = screen.getByLabelText('token')
    expect(token).toHaveAttribute('type', 'password')
    expect(token).toHaveValue('')
  })

  it('submits typed values parsed to their types', async () => {
    const user = userEvent.setup()
    const onSubmit = vi.fn()
    render(<Harness schema={schema} onSubmit={onSubmit} />)
    await user.type(screen.getByLabelText(/Source bucket/), 'gs://in')
    await user.type(screen.getByLabelText('ratio'), '0.5')
    await user.click(screen.getByRole('switch', { name: 'Dry run' }))
    await user.click(screen.getByRole('combobox', { name: 'mode' }))
    await user.click(await screen.findByRole('option', { name: 'full' }))
    await user.type(screen.getByLabelText('token'), 's3cret')
    await user.type(screen.getByLabelText('Filter'), '{{"kind": "csv"}')
    await user.click(screen.getByRole('button', { name: 'Go' }))
    expect(onSubmit).toHaveBeenCalledWith({
      source: 'gs://in',
      count: 10,
      ratio: 0.5,
      dryRun: false,
      mode: 'full',
      token: 's3cret',
      filter: { kind: 'csv' },
    })
  })

  it('blocks the submit while a required value is missing', async () => {
    const user = userEvent.setup()
    const onSubmit = vi.fn()
    render(<Harness schema={schema} onSubmit={onSubmit} />)
    await user.click(screen.getByRole('button', { name: 'Go' }))
    expect(onSubmit).not.toHaveBeenCalled()
    expect(screen.getByLabelText(/Source bucket/)).toHaveAccessibleDescription(/Required/)
  })

  it('refuses a number that does not parse and JSON that does not parse', async () => {
    const user = userEvent.setup()
    const onSubmit = vi.fn()
    render(<Harness schema={schema} onSubmit={onSubmit} />)
    await user.type(screen.getByLabelText(/Source bucket/), 'x')
    await user.clear(screen.getByLabelText(/count/))
    await user.type(screen.getByLabelText(/count/), '1.5')
    await user.type(screen.getByLabelText('ratio'), 'abc')
    await user.type(screen.getByLabelText('Filter'), '{{nope')
    await user.click(screen.getByRole('button', { name: 'Go' }))
    expect(onSubmit).not.toHaveBeenCalled()
    expect(screen.getByLabelText(/count/)).toHaveAccessibleDescription(/whole number/)
    expect(screen.getByLabelText('ratio')).toHaveAccessibleDescription(/number/)
    expect(screen.getByLabelText('Filter')).toHaveAccessibleDescription(/JSON/)
  })

  it.each([
    ['no schema', undefined],
    ['a schema without properties', { type: 'object' }],
    ['a schema that is not an object', { type: 'array', items: {} }],
  ])('falls back to one JSON editor for %s', async (_, s) => {
    const user = userEvent.setup()
    const onSubmit = vi.fn()
    render(<Harness schema={s} onSubmit={onSubmit} />)
    const editor = screen.getByLabelText('Params (JSON)')
    expect(editor.tagName).toBe('TEXTAREA')
    await user.clear(editor)
    await user.type(editor, '{{"a": 1}')
    await user.click(screen.getByRole('button', { name: 'Go' }))
    expect(onSubmit).toHaveBeenCalledWith({ a: 1 })
  })

  it('refuses whole params that are not a JSON object', async () => {
    const user = userEvent.setup()
    const onSubmit = vi.fn()
    render(<Harness schema={undefined} onSubmit={onSubmit} />)
    const editor = screen.getByLabelText('Params (JSON)')
    await user.clear(editor)
    await user.type(editor, '[[1]')
    await user.click(screen.getByRole('button', { name: 'Go' }))
    expect(onSubmit).not.toHaveBeenCalled()
    expect(editor).toHaveAccessibleDescription(/JSON object/)
  })

  it('sends no params for an empty whole editor', async () => {
    const user = userEvent.setup()
    const onSubmit = vi.fn()
    render(<Harness schema={undefined} onSubmit={onSubmit} />)
    await user.clear(screen.getByLabelText('Params (JSON)'))
    await user.click(screen.getByRole('button', { name: 'Go' }))
    expect(onSubmit).toHaveBeenCalledWith(undefined)
  })

  it('treats a sensitive property without a type as text, never as JSON', async () => {
    const user = userEvent.setup()
    const onSubmit = vi.fn()
    render(<Harness schema={{ type: 'object', properties: { pw: { 'x-sensitive': true } } }} onSubmit={onSubmit} />)
    const pw = screen.getByLabelText('pw')
    expect(pw).toHaveAttribute('type', 'password')
    await user.type(pw, 'hunter2')
    await user.click(screen.getByRole('button', { name: 'Go' }))
    expect(onSubmit).toHaveBeenCalledWith({ pw: 'hunter2' })
  })

  it('never shows what was typed in the error under a sensitive JSON field', async () => {
    const user = userEvent.setup()
    const onSubmit = vi.fn()
    render(<Harness schema={{ type: 'object', properties: { cfg: { type: 'object', 'x-sensitive': true } } }} onSubmit={onSubmit} />)
    const cfg = screen.getByLabelText('cfg')
    expect(cfg).toHaveAttribute('type', 'password')
    await user.type(cfg, 'hunter2')
    await user.click(screen.getByRole('button', { name: 'Go' }))
    expect(onSubmit).not.toHaveBeenCalled()
    expect(cfg).toHaveAccessibleDescription('Not valid JSON.')
    expect(cfg).not.toHaveAccessibleDescription(/hunter2/)
    expect(document.body.textContent).not.toContain('hunter2')
  })

  it('does not quote typed text in the error under a plain JSON field either', async () => {
    const user = userEvent.setup()
    render(<Harness schema={schema} onSubmit={() => {}} />)
    await user.type(screen.getByLabelText('Filter'), 'plaintext')
    await user.click(screen.getByRole('button', { name: 'Go' }))
    expect(screen.getByLabelText('Filter')).toHaveAccessibleDescription(/Not valid JSON/)
    expect(screen.getByLabelText('Filter')).not.toHaveAccessibleDescription(/plaintext/)
  })
})

describe('rebaseDraft', () => {
  const before = { type: 'object', properties: { a: { type: 'string' }, b: { type: 'integer' }, m: { enum: ['x', 'y'] } } }

  it('keeps values of properties that remain with the same kind and choices', () => {
    const after = { type: 'object', properties: { a: { type: 'string' }, b: { type: 'boolean' }, m: { enum: ['y', 'z'] }, c: { type: 'string', default: 'd' } } }
    expect(rebaseDraft(before, after, { a: 'typed', b: '3', m: '1' })).toEqual({ a: 'typed', b: false, m: '', c: 'd' })
  })

  it('drops a value whose property loses or gains x-sensitive', () => {
    const secret = { type: 'object', properties: { pw: { type: 'string', 'x-sensitive': true } } }
    const plain = { type: 'object', properties: { pw: { type: 'string' } } }
    expect(rebaseDraft(secret, plain, { pw: 'hunter2' })).toEqual({ pw: '' })
    expect(rebaseDraft(plain, secret, { pw: 'typed' })).toEqual({ pw: '' })
  })

  it('keeps the whole editor between schemas without properties', () => {
    expect(rebaseDraft(undefined, { type: 'object' }, { '': '{"k": 1}' })).toEqual({ '': '{"k": 1}' })
  })
})

describe('draftOf with initial params', () => {
  const schema = {
    type: 'object',
    properties: {
      day: { type: 'string', default: '2026-01-01' },
      count: { type: 'integer' },
      dry: { type: 'boolean' },
      mode: { enum: ['fast', 'slow'] },
      opts: { type: 'object' },
      token: { type: 'string', 'x-sensitive': true },
      note: { type: 'string' },
      left: { type: 'string', default: 'kept' },
    },
  }

  it('starts from the given values, never from a sensitive or masked one', () => {
    const d = draftOf(schema, { day: '2026-12-13', count: 7, dry: true, mode: 'slow', opts: { a: 1 }, token: 'plain?', note: '***' })
    expect(d).toEqual({ day: '2026-12-13', count: '7', dry: true, mode: '1', opts: '{\n  "a": 1\n}', token: '', note: '', left: 'kept' })
  })

  it('drops masked values from a schema without fields', () => {
    expect(draftOf(undefined, { a: 1, s: '***' })).toEqual({ '': '{\n  "a": 1\n}' })
  })

  it('starts empty a param that holds a masked value inside an object or an array', () => {
    const d = draftOf(schema, { day: '2026-12-13', opts: { db: { host: 'h', password: '***' } }, note: 'n' })
    expect(d.opts).toBe('')
    expect(d.day).toBe('2026-12-13')
    const list = { type: 'object', properties: { hosts: { type: 'array' }, keep: { type: 'array' } } }
    expect(draftOf(list, { hosts: [{ key: '***' }], keep: ['a', '*** not masked'] })).toEqual({ hosts: '', keep: '[\n  "a",\n  "*** not masked"\n]' })
  })

  it('drops a param that holds a masked value anywhere from a schema without fields', () => {
    expect(draftOf(undefined, { a: 1, db: { host: 'h', password: '***' }, hosts: [{ key: '***' }] })).toEqual({ '': '{\n  "a": 1\n}' })
  })
})

describe('holdsMasked', () => {
  it('finds the masked value at any depth, and only as a whole value', () => {
    expect(holdsMasked('***')).toBe(true)
    expect(holdsMasked({ a: { b: ['x', '***'] } })).toBe(true)
    expect(holdsMasked([[{ k: '***' }]])).toBe(true)
    expect(holdsMasked({ a: 'x***', b: 1, c: null, d: [true] })).toBe(false)
    expect(holdsMasked(undefined)).toBe(false)
  })
})
