import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { useState } from 'react'
import { describe, expect, it, vi } from 'vitest'
import { SchemaForm, type ConfigError } from './SchemaForm'

// Harness holds the value as a caller would and reports each change.
function Harness({ schema, initial = {}, onChange, errors }: { schema: unknown; initial?: Record<string, unknown>; onChange?: (v: Record<string, unknown>) => void; errors?: ConfigError[] }) {
  const [value, setValue] = useState(initial)
  return (
    <SchemaForm
      schema={schema}
      value={value}
      errors={errors}
      onChange={(v) => {
        setValue(v)
        onChange?.(v)
      }}
    />
  )
}

const last = (fn: ReturnType<typeof vi.fn>) => fn.mock.calls[fn.mock.calls.length - 1][0]

describe('SchemaForm', () => {
  it('renders a labelled control per field, marks required, shows descriptions', () => {
    render(
      <Harness
        schema={{
          type: 'object',
          required: ['url'],
          properties: {
            url: { type: 'string', title: 'URL', description: 'Where to send.' },
            retries: { type: 'integer' },
            mode: { enum: ['a', 'b'] },
          },
        }}
      />,
    )
    const url = screen.getByRole('textbox', { name: /URL/ })
    expect(url).toBeRequired()
    expect(url).toHaveAccessibleDescription('Where to send.')
    expect(screen.getByRole('textbox', { name: 'retries' })).not.toBeRequired()
    expect(screen.getByRole('combobox', { name: 'mode' })).toBeInTheDocument()
  })

  it('edits into a new object, keeps unknown keys, removes a cleared optional key', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    const initial = { name: 'x', extra: { keep: true } }
    render(<Harness schema={{ type: 'object', properties: { name: { type: 'string' } } }} initial={initial} onChange={onChange} />)
    const name = screen.getByRole('textbox', { name: 'name' })
    await user.type(name, 'y')
    expect(last(onChange)).toEqual({ name: 'xy', extra: { keep: true } })
    expect(last(onChange)).not.toBe(initial)
    expect(initial.name).toBe('x')
    await user.clear(name)
    expect(last(onChange)).toEqual({ extra: { keep: true } })
    expect(Object.hasOwn(last(onChange), 'name')).toBe(false)
  })

  it('parses numbers, keeps placeholders, refuses other text', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    render(<Harness schema={{ type: 'object', properties: { count: { type: 'number' } } }} onChange={onChange} />)
    const count = screen.getByRole('textbox', { name: 'count' })
    await user.type(count, '12')
    expect(last(onChange)).toEqual({ count: 12 })
    await user.clear(count)
    await user.type(count, '{{{{$.count}}')
    expect(last(onChange)).toEqual({ count: '{{$.count}}' })
    await user.clear(count)
    onChange.mockClear()
    await user.type(count, '12x')
    expect(count).toHaveValue('12x')
    expect(screen.getByText('Not a number or a parameter placeholder.')).toBeInTheDocument()
    expect(onChange.mock.calls.map((c) => c[0])).not.toContainEqual({ count: '12x' })
    expect(last(onChange)).toEqual({ count: 12 })
  })

  it('makes a boolean a switch that can take one parameter instead', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    render(<Harness schema={{ type: 'object', properties: { follow: { type: 'boolean', title: 'Follow' } } }} onChange={onChange} />)
    await user.click(screen.getByRole('switch', { name: 'Follow' }))
    expect(last(onChange)).toEqual({ follow: true })
    await user.click(screen.getByRole('button', { name: 'Use a parameter' }))
    const text = screen.getByRole('textbox', { name: 'Follow' })
    onChange.mockClear()
    await user.type(text, '{{{{$.a}} x')
    expect(screen.getByText('Not a parameter placeholder.')).toBeInTheDocument()
    expect(onChange.mock.calls.map((c) => c[0])).not.toContainEqual({ follow: '{{$.a}} x' })
    await user.clear(text)
    await user.type(text, '{{{{$.a}}')
    expect(last(onChange)).toEqual({ follow: '{{$.a}}' })
  })

  it('opens a boolean that holds a placeholder in parameter mode', () => {
    render(<Harness schema={{ type: 'object', properties: { follow: { type: 'boolean' } } }} initial={{ follow: '{{$.f}}' }} />)
    expect(screen.getByRole('textbox', { name: 'follow' })).toHaveValue('{{$.f}}')
  })

  it('masks a sensitive field and never shows its value elsewhere', async () => {
    const user = userEvent.setup()
    const secret = 'hunter2-value'
    const { container } = render(
      <Harness
        schema={{ type: 'object', properties: { token: { type: 'string', title: 'Token', 'x-sensitive': true }, n: { type: 'number', 'x-sensitive': true } } }}
        initial={{ token: secret }}
        errors={[{ path: '/token', message: 'too short' }]}
      />,
    )
    const token = screen.getByLabelText(/Token/)
    expect(token).toHaveAttribute('type', 'password')
    expect(token).toHaveAttribute('autocomplete', 'off')
    expect(token).toHaveValue(secret)
    expect(screen.getAllByText('Stored in the pipeline as written; masked in run history. For a secret, use a sensitive parameter ({{$.name}}) or a Secret.').length).toBeGreaterThan(0)
    expect(screen.queryByText(/readable in run history/)).toBeNull()
    await user.type(screen.getByLabelText('n'), 'abc')
    expect(screen.getByLabelText('n')).toHaveAttribute('type', 'password')
    expect(container.textContent).not.toContain(secret)
    expect(container.textContent).not.toContain('abc')
    for (const el of container.querySelectorAll('*')) {
      for (const attr of el.attributes) {
        if (attr.name === 'value') continue
        expect(attr.value).not.toContain(secret)
        expect(attr.value).not.toContain('abc')
      }
    }
  })

  it('adds, removes and moves array items, objects with nested fields', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    render(
      <Harness
        schema={{
          type: 'object',
          properties: {
            tags: { type: 'array', items: { type: 'string' } },
            headers: { type: 'array', title: 'Headers', items: { type: 'object', properties: { name: { type: 'string' } } } },
          },
        }}
        initial={{ tags: ['a', 'b', 'c'] }}
        onChange={onChange}
      />,
    )
    const tags = screen.getByRole('group', { name: 'tags' })
    await user.click(within(tags).getByRole('button', { name: 'Move item 1 down' }))
    expect(last(onChange).tags).toEqual(['b', 'a', 'c'])
    await user.click(within(tags).getByRole('button', { name: 'Move item 3 up' }))
    expect(last(onChange).tags).toEqual(['b', 'c', 'a'])
    await user.click(within(tags).getByRole('button', { name: 'Remove item 1' }))
    expect(last(onChange).tags).toEqual(['c', 'a'])
    await user.click(within(tags).getByRole('button', { name: 'Add' }))
    expect(last(onChange).tags).toEqual(['c', 'a', ''])

    const headers = screen.getByRole('group', { name: 'Headers' })
    await user.click(within(headers).getByRole('button', { name: 'Add' }))
    expect(last(onChange).headers).toEqual([{}])
    await user.type(within(headers).getByRole('textbox', { name: 'name' }), 'X')
    expect(last(onChange).headers).toEqual([{ name: 'X' }])
  })

  it('switches oneOf options, replacing that object with the option consts', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    render(
      <Harness
        schema={{
          type: 'object',
          properties: {
            auth: {
              title: 'Auth',
              oneOf: [
                { title: 'Basic', type: 'object', properties: { kind: { const: 'basic' }, user: { type: 'string' } } },
                { title: 'Token', type: 'object', properties: { kind: { const: 'token' }, token: { type: 'string' } } },
              ],
            },
          },
        }}
        initial={{ auth: { kind: 'basic', user: 'me' } }}
        onChange={onChange}
      />,
    )
    expect(screen.getByRole('textbox', { name: 'user' })).toHaveValue('me')
    await user.click(screen.getByRole('combobox', { name: 'Auth' }))
    await user.click(await screen.findByRole('option', { name: 'Token' }))
    expect(last(onChange)).toEqual({ auth: { kind: 'token' } })
    expect(screen.getByRole('textbox', { name: 'token' })).toBeInTheDocument()
    expect(screen.queryByRole('textbox', { name: 'user' })).toBeNull()
  })

  it('edits a json-kind field as JSON for that value alone', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    render(<Harness schema={{ type: 'object', properties: { body: { anyOf: [{ type: 'object' }, { type: 'string' }], title: 'Body' } } }} initial={{ body: { a: 1 }, other: 2 }} onChange={onChange} />)
    const editor = screen.getByRole('textbox', { name: 'Body' })
    expect(JSON.parse((editor as HTMLTextAreaElement).value)).toEqual({ a: 1 })
    await user.clear(editor)
    onChange.mockClear()
    await user.type(editor, '{{"b": 2')
    expect(screen.getByText('Not valid JSON.')).toBeInTheDocument()
    expect(onChange).not.toHaveBeenCalled()
    await user.type(editor, '}')
    expect(last(onChange)).toEqual({ body: { b: 2 }, other: 2 })
    expect(screen.queryByText('Not valid JSON.')).toBeNull()
  })

  it('places errors under fields, at the top of groups, and the rest above the form', () => {
    render(
      <Harness
        schema={{
          type: 'object',
          properties: {
            url: { type: 'string' },
            opts: { type: 'object', title: 'Options', properties: { depth: { type: 'integer' } } },
          },
        }}
        initial={{ opts: { depth: 1 } }}
        errors={[
          { path: '/url', message: 'required: url' },
          { path: '/opts', message: 'property name not allowed' },
          { path: '/opts/depth', message: 'must be >= 2' },
          { path: '', message: 'config is wrong' },
          { path: '/nope', message: 'unknown place' },
        ]}
      />,
    )
    expect(screen.getByRole('textbox', { name: 'url' })).toHaveAccessibleDescription('required: url')
    expect(screen.getByRole('textbox', { name: 'depth' })).toHaveAccessibleDescription('must be >= 2')
    const opts = screen.getByRole('group', { name: 'Options' })
    expect(within(opts).getByText('property name not allowed')).toBeInTheDocument()
    const top = screen.getByRole('list', { name: 'Config problems' })
    expect(within(top).getByText('config is wrong')).toBeInTheDocument()
    expect(within(top).getByText(/unknown place/)).toBeInTheDocument()
    expect(within(top).queryByText('required: url')).toBeNull()
  })

  it('renders markup in titles and descriptions as text', () => {
    const evil = '<img src=x onerror=alert(1)>'
    const { container } = render(<Harness schema={{ type: 'object', properties: { a: { type: 'string', title: evil, description: evil } } }} />)
    expect(container.querySelector('img')).toBeNull()
    expect(screen.getAllByText(evil).length).toBe(2)
  })

  it('shows one JSON editor when the schema has no properties', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    render(<Harness schema={{ type: 'object' }} initial={{ a: 1 }} onChange={onChange} />)
    const editor = screen.getByRole('textbox', { name: 'Config (JSON)' })
    await user.clear(editor)
    await user.type(editor, '{{"b": 1}')
    expect(last(onChange)).toEqual({ b: 1 })
  })
  it('says a value nested too deeply to write as JSON cannot be shown, and keeps it', () => {
    let deep: unknown = 1
    for (let i = 0; i < 10_000; i++) deep = [deep]
    const onChange = vi.fn()
    render(<Harness schema={{ type: 'object', properties: { n: { type: 'integer' } } }} initial={{ deep, n: 1 }} onChange={onChange} />)
    render(<Harness schema={{ type: 'object' }} initial={{ deep }} onChange={onChange} />)
    expect(screen.getAllByText('This value is too deeply nested to show.').length).toBeGreaterThan(0)
    expect(onChange).not.toHaveBeenCalled()
  })

  it('edits a value its field cannot hold as JSON, without losing it', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    render(<Harness schema={{ type: 'object', properties: { url: { type: 'string' }, n: { type: 'integer' } } }} initial={{ url: { env: 'URL' }, n: 1 }} onChange={onChange} />)
    const editor = screen.getByRole('textbox', { name: 'url' })
    expect(editor.tagName).toBe('TEXTAREA')
    await user.type(screen.getByRole('textbox', { name: 'n' }), '2')
    expect(last(onChange)).toEqual({ url: { env: 'URL' }, n: 12 })
  })

  it('keeps keys called __proto__ as plain properties', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    const schema = JSON.parse('{"type":"object","properties":{"__proto__":{"type":"string","title":"Proto"}}}')
    render(<Harness schema={schema} onChange={onChange} />)
    await user.type(screen.getByRole('textbox', { name: 'Proto' }), 'x')
    const v = last(onChange)
    expect(Object.getOwnPropertyDescriptor(v, '__proto__')?.value).toBe('x')
    expect(Object.getPrototypeOf(v)).toBe(Object.prototype)
    expect(({} as Record<string, unknown>).x).toBeUndefined()
  })

  it('disables every control when disabled', () => {
    render(<SchemaForm schema={{ type: 'object', properties: { a: { type: 'string' }, b: { type: 'boolean' } } }} value={{}} onChange={() => {}} disabled />)
    expect(screen.getByRole('textbox', { name: 'a' })).toBeDisabled()
    expect(screen.getByRole('switch', { name: 'b' })).toBeDisabled()
  })
  describe('values holding sensitive fields', () => {
    const secret = 'tok-SECRET-123'
    const hidden = (container: HTMLElement) => {
      expect(container.textContent).not.toContain(secret)
      for (const el of container.querySelectorAll('*')) for (const a of el.attributes) expect(a.value).not.toContain(secret)
      for (const el of container.querySelectorAll('textarea, input')) expect((el as HTMLInputElement).value).not.toContain(secret)
    }
    const cases: [string, Record<string, unknown>, Record<string, unknown>][] = [
      [
        'an additionalProperties parent',
        { auth: { type: 'object', title: 'Auth', additionalProperties: { type: 'string' }, properties: { token: { type: 'string', 'x-sensitive': true } } } },
        { auth: { token: secret } },
      ],
      ['a marker under anyOf', { auth: { title: 'Auth', anyOf: [{ type: 'object', properties: { token: { 'x-sensitive': true } } }, { type: 'string' }] } }, { auth: { token: secret } }],
      ['a marker under additionalProperties', { auth: { type: 'object', title: 'Auth', additionalProperties: { type: 'string', 'x-sensitive': true } } }, { auth: { k: secret } }],
      ['a marker in array items', { auth: { type: 'array', title: 'Auth', items: { $ref: '#/x', 'x-sensitive': true } } }, { auth: [secret] }],
      ['an unresolved $ref', { auth: { title: 'Auth', $ref: '#/$defs/creds' } }, { auth: { token: secret } }],
      ['a value that does not fit its object field', { auth: { type: 'object', title: 'Auth', properties: { token: { type: 'string', 'x-sensitive': true } } } }, { auth: [secret] }],
    ]
    it.each(cases)('keeps the JSON editor closed for %s until asked', async (_, properties, initial) => {
      const user = userEvent.setup()
      const { container } = render(<Harness schema={{ type: 'object', properties }} initial={initial} />)
      expect(screen.getByText('Contains fields marked sensitive.')).toBeInTheDocument()
      expect(screen.queryByRole('textbox', { name: 'Auth' })).toBeNull()
      hidden(container)
      await user.click(screen.getByRole('button', { name: 'Show and edit as JSON' }))
      expect((screen.getByRole('textbox', { name: 'Auth' }) as HTMLTextAreaElement).value).toContain(secret)
    })

    it('keeps it closed past the depth limit', () => {
      let s: Record<string, unknown> = { type: 'string', 'x-sensitive': true }
      for (let i = 0; i < 8; i++) s = { type: 'object', title: `L${i}`, properties: { n: s } }
      let v: unknown = secret
      for (let i = 0; i < 7; i++) v = { n: v }
      const { container } = render(<Harness schema={{ type: 'object', properties: { root: s } }} initial={{ root: v as Record<string, unknown> }} />)
      expect(screen.getByText('Contains fields marked sensitive.')).toBeInTheDocument()
      hidden(container)
    })

    it('keeps it closed for the whole-config editor', () => {
      const { container } = render(<Harness schema={{ type: 'object', additionalProperties: { 'x-sensitive': true } }} initial={{ a: secret }} />)
      expect(screen.getByText('Contains fields marked sensitive.')).toBeInTheDocument()
      hidden(container)
    })

    it('keeps the password input for a sensitive scalar whose value does not fit', () => {
      render(<Harness schema={{ type: 'object', properties: { pin: { type: 'integer', 'x-sensitive': true } } }} initial={{ pin: secret }} />)
      expect(screen.getByLabelText('pin')).toHaveAttribute('type', 'password')
      expect(screen.queryByText('Contains fields marked sensitive.')).toBeNull()
    })

    it('opens a JSON field with no marker at once', () => {
      render(<Harness schema={{ type: 'object', properties: { body: { $comment: 'x', type: ['string', 'null'] } } }} initial={{ body: 'a' }} />)
      expect(screen.getByRole('textbox', { name: 'body' })).toBeInTheDocument()
    })
  })

  it('renders a sensitive enum as a password input', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    const { container } = render(<Harness schema={{ type: 'object', properties: { tier: { enum: ['gold', 'silver', 3], 'x-sensitive': true } } }} onChange={onChange} />)
    expect(screen.queryByRole('combobox')).toBeNull()
    const input = screen.getByLabelText('tier')
    expect(input).toHaveAttribute('type', 'password')
    expect(container.textContent).not.toContain('gold')
    await user.type(input, 'go')
    expect(last(onChange)).toEqual({ tier: 'go' })
    await user.clear(input)
    await user.type(input, '3')
    expect(last(onChange)).toEqual({ tier: 3 })
  })

  it('refuses hex and binary numbers', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    render(<Harness schema={{ type: 'object', properties: { n: { type: 'number' } } }} onChange={onChange} />)
    const n = screen.getByRole('textbox', { name: 'n' })
    for (const [t, parsed] of [['0x10', 16], ['0b1', 1], ['0o7', 7], ['.5', 0.5]] as const) {
      await user.clear(n)
      onChange.mockClear()
      await user.type(n, t)
      expect(screen.getByText('Not a number or a parameter placeholder.')).toBeInTheDocument()
      expect(onChange.mock.calls.map((c) => c[0])).not.toContainEqual({ n: parsed })
    }
    await user.clear(n)
    await user.type(n, '-1.5e3')
    expect(last(onChange)).toEqual({ n: -1500 })
  })

  it('never clears an array item to nothing: the control stays and the value is kept', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    render(
      <Harness
        schema={{ type: 'object', properties: { ns: { type: 'array', items: { type: 'number' } }, bs: { type: 'array', items: { type: 'boolean' } } } }}
        initial={{ ns: [5], bs: ['{{$.b}}'] }}
        onChange={onChange}
      />,
    )
    const ns = screen.getByRole('group', { name: 'ns' })
    const n = within(ns).getByRole('textbox', { name: 'Item 1' })
    await user.clear(n)
    expect(within(ns).getByRole('textbox', { name: 'Item 1' })).toBe(n)
    expect(n.tagName).toBe('INPUT')
    expect(within(ns).getByText('Enter a value or remove the item.')).toBeInTheDocument()
    expect(onChange).not.toHaveBeenCalled()
    await user.type(n, '7')
    expect(last(onChange)).toEqual({ ns: [7], bs: ['{{$.b}}'] })

    const bs = screen.getByRole('group', { name: 'bs' })
    const b = within(bs).getByRole('textbox', { name: 'Item 1' })
    onChange.mockClear()
    await user.clear(b)
    expect(onChange).not.toHaveBeenCalled()
    expect(within(bs).getByRole('textbox', { name: 'Item 1' })).toBe(b)
    expect(within(bs).getByText('Enter a value or remove the item.')).toBeInTheDocument()
  })

  it('removes an optional object again when the edit that made it leaves it empty', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    render(<Harness schema={{ type: 'object', properties: { opts: { type: 'object', properties: { a: { type: 'string' } } } } }} initial={{ x: 1 }} onChange={onChange} />)
    const a = screen.getByRole('textbox', { name: 'a' })
    await user.type(a, 'v')
    expect(last(onChange)).toEqual({ x: 1, opts: { a: 'v' } })
    await user.clear(a)
    expect(last(onChange)).toEqual({ x: 1 })
  })
  describe('revealing a value that holds sensitive fields', () => {
    const itemSchema = { type: 'object', properties: { token: { type: 'string', 'x-sensitive': true } } }
    const arraySchema = { type: 'object', properties: { creds: { type: 'array', items: itemSchema } } }
    // Items that do not fit their object field fall back to JSON editors.
    const initial = { creds: [['secret-A'], ['secret-B']] }
    const shows = (container: HTMLElement, s: string) =>
      [...container.querySelectorAll('textarea, input')].some((el) => (el as HTMLTextAreaElement).value.includes(s)) || (container.textContent ?? '').includes(s)

    it('hides again after removing the revealed item', async () => {
      const user = userEvent.setup()
      const { container } = render(<Harness schema={arraySchema} initial={initial} />)
      await user.click(screen.getAllByRole('button', { name: 'Show and edit as JSON' })[0])
      expect(shows(container, 'secret-A')).toBe(true)
      await user.click(screen.getByRole('button', { name: 'Remove item 1' }))
      expect(shows(container, 'secret-B')).toBe(false)
      await user.click(screen.getByRole('button', { name: 'Show and edit as JSON' }))
      expect(shows(container, 'secret-B')).toBe(true)
    })

    it('hides again after removing an item before the revealed one', async () => {
      const user = userEvent.setup()
      const { container } = render(<Harness schema={arraySchema} initial={initial} />)
      await user.click(screen.getAllByRole('button', { name: 'Show and edit as JSON' })[1])
      await user.click(screen.getByRole('button', { name: 'Remove item 1' }))
      expect(shows(container, 'secret-B')).toBe(false)
    })

    it('hides again after moving the revealed item', async () => {
      const user = userEvent.setup()
      const { container } = render(<Harness schema={arraySchema} initial={initial} />)
      await user.click(screen.getAllByRole('button', { name: 'Show and edit as JSON' })[0])
      await user.click(screen.getByRole('button', { name: 'Move item 1 down' }))
      expect(shows(container, 'secret-A')).toBe(false)
      expect(shows(container, 'secret-B')).toBe(false)
    })

    it('stays open while typing in a revealed item', async () => {
      const user = userEvent.setup()
      const onChange = vi.fn()
      render(<Harness schema={arraySchema} initial={initial} onChange={onChange} />)
      await user.click(screen.getAllByRole('button', { name: 'Show and edit as JSON' })[0])
      const editor = screen.getByRole('textbox', { name: 'Item 1' })
      await user.clear(editor)
      await user.type(editor, '[["x"]')
      expect(screen.getByRole('textbox', { name: 'Item 1' })).toBe(editor)
      expect(last(onChange)).toEqual({ creds: [['x'], ['secret-B']] })
    })

    const fieldSchema = { type: 'object', properties: { auth: { type: 'object', title: 'Auth', unevaluatedProperties: { 'x-sensitive': true } } } }

    it('survives a rerender and value changes while typing; a remount hides again', async () => {
      const user = userEvent.setup()
      const onChange = vi.fn()
      const { rerender, unmount } = render(<Harness schema={fieldSchema} initial={{ auth: { k: 'secret-C' } }} onChange={onChange} />)
      expect(screen.queryByRole('textbox', { name: 'Auth' })).toBeNull()
      await user.click(screen.getByRole('button', { name: 'Show and edit as JSON' }))
      const editor = screen.getByRole('textbox', { name: 'Auth' })
      await user.clear(editor)
      await user.type(editor, '{{"k": "v"}')
      expect(last(onChange)).toEqual({ auth: { k: 'v' } })
      rerender(<Harness schema={fieldSchema} initial={{ auth: { k: 'secret-C' } }} onChange={onChange} errors={[{ path: '/auth', message: 'bad' }]} />)
      expect(screen.getByRole('textbox', { name: 'Auth' })).toBe(editor)
      unmount()
      const { container } = render(<Harness schema={fieldSchema} initial={{ auth: { k: 'secret-C' } }} />)
      expect(screen.queryByRole('textbox', { name: 'Auth' })).toBeNull()
      expect(container.textContent).not.toContain('secret-C')
    })
  })
  it('keeps closed an object whose property named default is sensitive', async () => {
    const user = userEvent.setup()
    const schema = {
      type: 'object',
      properties: { auth: { type: 'object', title: 'Auth', additionalProperties: { type: 'string' }, properties: { default: { type: 'string', 'x-sensitive': true } } } },
    }
    const { container } = render(<Harness schema={schema} initial={{ auth: { default: 'secret-D' } }} />)
    expect(container.textContent).not.toContain('secret-D')
    expect(screen.queryByRole('textbox', { name: 'Auth' })).toBeNull()
    await user.click(screen.getByRole('button', { name: 'Show and edit as JSON' }))
    expect((screen.getByRole('textbox', { name: 'Auth' }) as HTMLTextAreaElement).value).toContain('secret-D')
  })

  it('keeps focus on the move button after a move, and still re-hides', async () => {
    const user = userEvent.setup()
    const schema = { type: 'object', properties: { creds: { type: 'array', items: { type: 'object', properties: { token: { type: 'string', 'x-sensitive': true } } } } } }
    const { container } = render(<Harness schema={schema} initial={{ creds: [['secret-A'], ['secret-B']] }} />)
    await user.click(screen.getAllByRole('button', { name: 'Show and edit as JSON' })[0])
    const down = screen.getByRole('button', { name: 'Move item 1 down' })
    down.focus()
    await user.keyboard('{Enter}')
    expect(document.activeElement).not.toBe(document.body)
    expect(document.activeElement?.getAttribute('aria-label') ?? '').toMatch(/^Move item/)
    const values = [...container.querySelectorAll('textarea, input')].map((el) => (el as HTMLInputElement).value).join(' ')
    expect(values).not.toContain('secret-A')
    expect(values).not.toContain('secret-B')
  })
  describe('array buttons and keyboard focus', () => {
    const schema = { type: 'object', properties: { tags: { type: 'array', items: { type: 'string' } } } }

    it('moves the same item two places on Enter twice', async () => {
      const user = userEvent.setup()
      const onChange = vi.fn()
      render(<Harness schema={schema} initial={{ tags: ['a', 'b', 'c'] }} onChange={onChange} />)
      screen.getByRole('button', { name: 'Move item 1 down' }).focus()
      await user.keyboard('{Enter}')
      expect(document.activeElement).toBe(screen.getByRole('button', { name: 'Move item 2 down' }))
      await user.keyboard('{Enter}')
      expect(last(onChange).tags).toEqual(['b', 'c', 'a'])
      // now last: its down button is disabled, so focus is on its up button
      expect(document.activeElement).toBe(screen.getByRole('button', { name: 'Move item 3 up' }))
    })

    it('moves the same item up and lands on its down button at the top', async () => {
      const user = userEvent.setup()
      const onChange = vi.fn()
      render(<Harness schema={schema} initial={{ tags: ['a', 'b', 'c'] }} onChange={onChange} />)
      screen.getByRole('button', { name: 'Move item 3 up' }).focus()
      await user.keyboard('{Enter}')
      expect(document.activeElement).toBe(screen.getByRole('button', { name: 'Move item 2 up' }))
      await user.keyboard('{Enter}')
      expect(last(onChange).tags).toEqual(['c', 'a', 'b'])
      expect(document.activeElement).toBe(screen.getByRole('button', { name: 'Move item 1 down' }))
    })

    it('removes one item on Enter twice: focus goes to Add', async () => {
      const user = userEvent.setup()
      const onChange = vi.fn()
      render(<Harness schema={schema} initial={{ tags: ['a', 'b', 'c'] }} onChange={onChange} />)
      screen.getByRole('button', { name: 'Remove item 1' }).focus()
      await user.keyboard('{Enter}')
      expect(document.activeElement).toBe(screen.getByRole('button', { name: 'Add' }))
      await user.keyboard('{Enter}')
      const tags = last(onChange).tags
      expect(tags.slice(0, 2)).toEqual(['b', 'c'])
      expect(onChange.mock.calls.filter((c) => c[0].tags.length < 3)).toHaveLength(1)
    })
  })

  describe('code and multiline fields', () => {
    it('draws an x-lang string as a labelled code editor that edits the string', async () => {
      const user = userEvent.setup()
      const onChange = vi.fn()
      render(
        <Harness
          schema={{ type: 'object', required: ['sql'], properties: { sql: { type: 'string', title: 'Query', description: 'The SQL to run.', 'x-lang': 'sql' }, note: { type: 'string', 'x-lang': 'text' } } }}
          errors={[{ path: '/sql', message: 'bad query' }]}
          onChange={onChange}
        />,
      )
      const sql = screen.getByRole('textbox', { name: 'Query' })
      expect(sql).toHaveAttribute('data-lang', 'sql')
      expect(sql).toHaveAccessibleDescription('The SQL to run. bad query')
      expect(sql).toHaveAttribute('aria-invalid', 'true')
      await user.type(sql, 'SELECT 1{Enter}FROM t')
      expect(last(onChange)).toEqual({ sql: 'SELECT 1\nFROM t' })
      const note = screen.getByRole('textbox', { name: 'note' })
      expect(note.tagName).toBe('TEXTAREA')
      await user.type(note, 'a{Enter}b')
      expect(last(onChange)).toEqual({ sql: 'SELECT 1\nFROM t', note: 'a\nb' })
      await user.clear(note)
      expect(last(onChange)).toEqual({ sql: 'SELECT 1\nFROM t' })
    })

    it('draws format textarea as a multiline editor, and a code editor inside an array of objects', async () => {
      const user = userEvent.setup()
      const onChange = vi.fn()
      render(
        <Harness
          schema={{
            type: 'object',
            properties: {
              body: { type: 'string', format: 'textarea', default: 'hello' },
              routes: { type: 'array', items: { type: 'object', properties: { filter: { type: 'string', 'x-lang': 'javascript' } } } },
            },
          }}
          initial={{ routes: [{ filter: 'row.a > 1' }] }}
          onChange={onChange}
        />,
      )
      const body = screen.getByRole('textbox', { name: 'body' })
      expect(body.tagName).toBe('TEXTAREA')
      expect(body).toHaveAttribute('placeholder', 'hello')
      const filter = screen.getByRole('textbox', { name: 'filter' })
      expect(filter).toHaveAttribute('data-lang', 'javascript')
      expect(filter).toHaveValue('row.a > 1')
      await user.type(filter, '0')
      expect(last(onChange)).toEqual({ routes: [{ filter: 'row.a > 10' }] })
    })

    it('keeps a sensitive x-lang string a password input', () => {
      render(<Harness schema={{ type: 'object', properties: { s: { type: 'string', 'x-lang': 'sql', 'x-sensitive': true } } }} initial={{ s: 'x' }} />)
      expect(screen.getByLabelText('s')).toHaveAttribute('type', 'password')
    })
  })

  describe('map fields', () => {
    const schema = {
      type: 'object',
      properties: {
        fields: { type: 'object', title: 'Fields', additionalProperties: { enum: ['seq', 'int', 'string'], 'x-enumTitles': { seq: 'Sequence', int: 'Integer' } } },
      },
    }

    it('edits keys and values in rows, in the order entered', async () => {
      const user = userEvent.setup()
      const onChange = vi.fn()
      render(<Harness schema={schema} initial={{ fields: { id: 'seq', name: 'string' } }} onChange={onChange} />)
      const group = screen.getByRole('group', { name: 'Fields' })
      expect(within(group).getByRole('textbox', { name: 'Key 1' })).toHaveValue('id')
      expect(within(group).getByRole('combobox', { name: 'Value 1' })).toHaveTextContent('Sequence')
      expect(within(group).getByRole('combobox', { name: 'Value 2' })).toHaveTextContent('string')
      await user.clear(within(group).getByRole('textbox', { name: 'Key 2' }))
      await user.type(within(group).getByRole('textbox', { name: 'Key 2' }), 'title')
      expect(Object.entries(last(onChange).fields)).toEqual([
        ['id', 'seq'],
        ['title', 'string'],
      ])
      await user.click(within(group).getByRole('combobox', { name: 'Value 1' }))
      await user.click(await screen.findByRole('option', { name: 'Integer' }))
      expect(last(onChange).fields).toEqual({ id: 'int', title: 'string' })
      await user.click(within(group).getByRole('button', { name: 'Add' }))
      await user.type(within(group).getByRole('textbox', { name: 'Key 3' }), 'n')
      expect(Object.entries(last(onChange).fields)).toEqual([
        ['id', 'int'],
        ['title', 'string'],
        ['n', 'seq'],
      ])
      await user.click(within(group).getByRole('button', { name: 'Remove row 1' }))
      expect(Object.entries(last(onChange).fields)).toEqual([
        ['title', 'string'],
        ['n', 'seq'],
      ])
    })

    it('shows a duplicate or empty key at its row and never writes it over another key', async () => {
      const user = userEvent.setup()
      const onChange = vi.fn()
      render(<Harness schema={schema} initial={{ fields: { id: 'seq', name: 'string' } }} onChange={onChange} />)
      const group = screen.getByRole('group', { name: 'Fields' })
      const key2 = within(group).getByRole('textbox', { name: 'Key 2' })
      await user.clear(key2)
      expect(key2).toHaveAccessibleDescription('Enter a key.')
      expect(last(onChange).fields).toEqual({ id: 'seq' })
      await user.type(key2, 'id')
      expect(key2).toHaveAttribute('aria-invalid', 'true')
      expect(key2).toHaveAccessibleDescription('Another row has this key.')
      expect(last(onChange).fields).toEqual({ id: 'seq' })
      await user.type(key2, '2')
      expect(last(onChange).fields).toEqual({ id: 'seq', id2: 'string' })
      expect(key2).not.toHaveAttribute('aria-invalid')
    })

    it('draws scalar values with their own field, and keeps a value it cannot hold as JSON', async () => {
      const user = userEvent.setup()
      const onChange = vi.fn()
      render(<Harness schema={{ type: 'object', properties: { limits: { type: 'object', additionalProperties: { type: 'integer' } } } }} initial={{ limits: { a: 1 } }} onChange={onChange} />)
      await user.type(screen.getByRole('textbox', { name: 'Value 1' }), '2')
      expect(last(onChange)).toEqual({ limits: { a: 12 } })
      const { unmount } = render(<Harness schema={{ type: 'object', properties: { m: { type: 'object', title: 'M', additionalProperties: { type: 'integer' } } } }} initial={{ m: { a: 'x' } }} />)
      expect(JSON.parse((screen.getByRole('textbox', { name: 'M' }) as HTMLTextAreaElement).value)).toEqual({ a: 'x' })
      unmount()
    })

    it('places server errors at a row', () => {
      render(<Harness schema={schema} initial={{ fields: { id: 'seq' } }} errors={[{ path: '/fields/id', message: 'nope' }]} />)
      expect(screen.queryByRole('list', { name: 'Config problems' })).toBeNull()
      expect(screen.getByRole('combobox', { name: 'Value 1' })).toHaveAccessibleDescription('nope')
    })
  })

  describe('hints', () => {
    it('says number ranges, select defaults and shows defaults as placeholders', () => {
      render(
        <Harness
          schema={{
            type: 'object',
            properties: {
              code: { type: 'integer', description: 'Exit code.', minimum: 0, maximum: 255 },
              delay: { type: 'integer', minimum: 0, default: 10 },
              timeout: { type: 'integer', description: 'Time per row', maximum: 600000 },
              port: { type: 'string', description: 'A port name.', pattern: '^[a-z]+$', default: 'out' },
              format: { enum: ['ndjson', 'csv'], default: 'ndjson', 'x-enumTitles': ['NDJSON', 'CSV'] },
            },
          }}
        />,
      )
      expect(screen.getByRole('textbox', { name: 'code' })).toHaveAccessibleDescription('Exit code. 0 to 255')
      const delay = screen.getByRole('textbox', { name: 'delay' })
      expect(delay).toHaveAccessibleDescription('At least 0')
      expect(delay).toHaveAttribute('placeholder', '10')
      expect(screen.getByRole('textbox', { name: 'timeout' })).toHaveAccessibleDescription('Time per row. At most 600000')
      const port = screen.getByRole('textbox', { name: 'port' })
      expect(port).toHaveAccessibleDescription('A port name.')
      expect(port).toHaveAttribute('placeholder', 'out')
      expect(screen.queryByText(/\^\[a-z\]/)).toBeNull()
      expect(screen.getByRole('combobox', { name: 'format' })).toHaveAccessibleDescription('Default: NDJSON')
    })
  })

  it('labels enum choices with x-enumTitles and stores the raw value', async () => {
    const user = userEvent.setup()
    const onChange = vi.fn()
    render(<Harness schema={{ type: 'object', properties: { mode: { enum: ['bytes', 'lines'], 'x-enumTitles': ['Raw bytes'] } } }} onChange={onChange} />)
    await user.click(screen.getByRole('combobox', { name: 'mode' }))
    expect(await screen.findByRole('option', { name: 'lines' })).toBeInTheDocument()
    await user.click(screen.getByRole('option', { name: 'Raw bytes' }))
    expect(last(onChange)).toEqual({ mode: 'bytes' })
    expect(screen.getByRole('combobox', { name: 'mode' })).toHaveTextContent('Raw bytes')
  })

  describe('list items', () => {
    const schema = {
      type: 'object',
      properties: {
        routes: {
          type: 'array',
          title: 'Routes',
          'x-key': 'port',
          items: { type: 'object', properties: { port: { type: 'string' }, filter: { type: 'string' }, limit: { type: 'integer', default: 5 }, on: { type: 'boolean', default: true } } },
        },
      },
    }

    it('fills a new item from the defaults of its properties', async () => {
      const user = userEvent.setup()
      const onChange = vi.fn()
      render(<Harness schema={schema} onChange={onChange} />)
      await user.click(within(screen.getByRole('group', { name: 'Routes' })).getByRole('button', { name: 'Add' }))
      expect(last(onChange)).toEqual({ routes: [{ limit: 5, on: true }] })
    })

    it('names each item by its x-key property, else Item N', async () => {
      const user = userEvent.setup()
      render(<Harness schema={schema} initial={{ routes: [{ port: 'big' }, { filter: 'x' }] }} />)
      expect(screen.getByRole('group', { name: 'big' })).toBeInTheDocument()
      const second = screen.getByRole('group', { name: 'Item 2' })
      await user.type(within(second).getByRole('textbox', { name: 'port' }), 'rest')
      expect(screen.getByRole('group', { name: 'rest' })).toBeInTheDocument()
    })

    it('renders an x-key value as text', () => {
      render(<Harness schema={schema} initial={{ routes: [{ port: '<b>x</b>' }] }} />)
      expect(screen.getByRole('group', { name: '<b>x</b>' })).toBeInTheDocument()
    })

    it('marks no item header required; the item fields keep their marks', () => {
      const required = {
        type: 'object',
        required: ['routes'],
        properties: {
          routes: { type: 'array', title: 'Routes', 'x-key': 'port', items: { type: 'object', required: ['port'], properties: { port: { type: 'string', title: 'Port' } } } },
          lists: { type: 'array', title: 'Lists', items: { type: 'array', items: { type: 'string' } } },
          maps: { type: 'array', title: 'Maps', items: { type: 'object', additionalProperties: { type: 'string' } } },
        },
      }
      render(<Harness schema={required} initial={{ routes: [{ port: 'paid' }], lists: [['a']], maps: [{ k: 'v' }] }} />)
      const legend = (name: string) => screen.getByRole('group', { name }).querySelector('legend')?.textContent
      expect(legend('Routes')).toBe('Routes*')
      expect(legend('paid')).toBe('paid')
      expect(screen.getAllByRole('group', { name: 'Item 1' }).map((g) => g.querySelector('legend')?.textContent)).toEqual(['Item 1', 'Item 1'])
      const item = screen.getByRole('group', { name: 'paid' })
      expect(within(item).getByText('Port').textContent).toBe('Port*')
    })
  })

  describe('map rows and item names after review', () => {
    const schema = {
      type: 'object',
      properties: {
        fields: { type: 'object', title: 'Fields', additionalProperties: { enum: ['seq', 'int', 'string'] } },
      },
    }

    it('never gives a later key the value of an earlier row renamed onto it', async () => {
      const user = userEvent.setup()
      const onChange = vi.fn()
      render(<Harness schema={schema} initial={{ fields: { id: 'seq', name: 'string' } }} onChange={onChange} />)
      const group = screen.getByRole('group', { name: 'Fields' })
      const key1 = within(group).getByRole('textbox', { name: 'Key 1' })
      await user.clear(key1)
      await user.type(key1, 'name')
      expect(last(onChange).fields).toEqual({ name: 'string' })
      expect(key1).toHaveAttribute('aria-invalid', 'true')
      expect(key1).toHaveAccessibleDescription('Another row has this key.')
      expect(within(group).getByRole('textbox', { name: 'Key 2' })).not.toHaveAttribute('aria-invalid')
      // Removing the row that holds the key lets the held row take it.
      await user.click(within(group).getByRole('button', { name: 'Remove row 2' }))
      expect(last(onChange).fields).toEqual({ name: 'seq' })
    })

    it('lists rows held back in the config problems, and clears them when fixed', async () => {
      const user = userEvent.setup()
      render(<Harness schema={schema} initial={{ fields: { id: 'seq' } }} />)
      const group = screen.getByRole('group', { name: 'Fields' })
      await user.click(within(group).getByRole('button', { name: 'Add' }))
      const problems = screen.getByRole('list', { name: 'Config problems' })
      expect(problems).toHaveTextContent('/fields')
      expect(problems).toHaveTextContent('Key 2 is not saved: Enter a key.')
      await user.type(within(group).getByRole('textbox', { name: 'Key 2' }), 'x')
      expect(screen.queryByRole('list', { name: 'Config problems' })).toBeNull()
    })

    it('keeps an absent optional map absent after Add then Remove', async () => {
      const user = userEvent.setup()
      const onChange = vi.fn()
      render(<Harness schema={schema} initial={{ other: 1 }} onChange={onChange} />)
      const group = screen.getByRole('group', { name: 'Fields' })
      await user.click(within(group).getByRole('button', { name: 'Add' }))
      expect(Object.hasOwn(last(onChange), 'fields')).toBe(false)
      await user.click(within(group).getByRole('button', { name: 'Remove row 1' }))
      expect(last(onChange)).toEqual({ other: 1 })
    })

    it('keeps an empty key the config already has while other rows are edited', async () => {
      const user = userEvent.setup()
      const onChange = vi.fn()
      render(<Harness schema={{ type: 'object', properties: { m: { type: 'object', title: 'M', additionalProperties: { type: 'integer' } } } }} initial={{ m: { '': 1, a: 2 } }} onChange={onChange} />)
      const group = screen.getByRole('group', { name: 'M' })
      expect(within(group).getByRole('textbox', { name: 'Key 1' })).not.toHaveAttribute('aria-invalid')
      await user.type(within(group).getByRole('textbox', { name: 'Value 2' }), '3')
      expect(last(onChange)).toEqual({ m: { '': 1, a: 23 } })
    })

    it('never names an item by a sensitive x-key property', () => {
      render(
        <Harness
          schema={{
            type: 'object',
            properties: {
              creds: { type: 'array', title: 'Creds', 'x-key': 'token', items: { type: 'object', properties: { token: { type: 'string', 'x-sensitive': true } } } },
            },
          }}
          initial={{ creds: [{ token: 's3cr3t' }] }}
        />,
      )
      expect(screen.getByRole('group', { name: 'Item 1' })).toBeInTheDocument()
      expect(screen.queryByText('s3cr3t')).toBeNull()
      expect(screen.queryByRole('group', { name: 's3cr3t' })).toBeNull()
    })

    it('shows a server error at a code field inside an array item', () => {
      render(
        <Harness
          schema={{ type: 'object', properties: { routes: { type: 'array', items: { type: 'object', properties: { filter: { type: 'string', 'x-lang': 'javascript' } } } } } }}
          initial={{ routes: [{ filter: 'row.' }] }}
          errors={[{ path: '/routes/0/filter', message: 'does not compile' }]}
        />,
      )
      expect(screen.queryByRole('list', { name: 'Config problems' })).toBeNull()
      const filter = screen.getByRole('textbox', { name: 'filter' })
      expect(filter).toHaveAccessibleDescription('does not compile')
      expect(filter).toHaveAttribute('aria-invalid', 'true')
    })
  })
})

