import { describe, expect, it } from 'vitest'
import { parseTyped } from './json'

describe('parseTyped', () => {
  it('parses JSON', () => {
    expect(parseTyped('{"a":1}')).toEqual({ ok: true, value: { a: 1 } })
  })

  it.each(['hunter2', '{"pw": hunter2}', '{hunter2'])('answers exactly "Not valid JSON." for %j', (text) => {
    expect(parseTyped(text)).toEqual({ ok: false, error: 'Not valid JSON.' })
  })

  // Text that looks like the position an engine reports must not come
  // back as one.
  it.each([
    ['position 4821', ['4821', 'position']],
    ['"line 3 column 9', ['3', '9', 'line', 'column']],
  ])('takes nothing from %j', (text, typed) => {
    const r = parseTyped(text)
    expect(r).toEqual({ ok: false, error: 'Not valid JSON.' })
    if (!r.ok) for (const t of typed) expect(r.error).not.toContain(t)
  })
})
