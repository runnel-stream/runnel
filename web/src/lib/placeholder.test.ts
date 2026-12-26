import { describe, expect, it } from 'vitest'
import { hasPlaceholder, isPlaceholder } from './placeholder'

describe('isPlaceholder', () => {
  it('accepts a whole-string placeholder, with optional spaces', () => {
    expect(isPlaceholder('{{$.a.b_c}}')).toBe(true)
    expect(isPlaceholder('{{ $.a }}')).toBe(true)
    expect(isPlaceholder('{{\t$.A_1.b\n}}')).toBe(true)
    expect(isPlaceholder('{{$._x}}')).toBe(true)
  })

  it('refuses text around a placeholder and malformed paths', () => {
    expect(isPlaceholder('x{{$.a}}')).toBe(false)
    expect(isPlaceholder('{{$.a}} ')).toBe(false)
    expect(isPlaceholder('{{$.a}}{{$.b}}')).toBe(false)
    expect(isPlaceholder('{{$.}}')).toBe(false)
    expect(isPlaceholder('{{$.1a}}')).toBe(false)
    expect(isPlaceholder('{{$.a.}}')).toBe(false)
    expect(isPlaceholder('{{$.a-b}}')).toBe(false)
    expect(isPlaceholder('{{ a }}')).toBe(false)
    expect(isPlaceholder('{{$a}}')).toBe(false)
    expect(isPlaceholder('')).toBe(false)
  })

  it('takes as spaces only what Go regexp \\s matches', () => {
    // RE2's \s is [\t\n\f\r ]: a vertical tab or a no-break space is not.
    expect(isPlaceholder('{{\v$.a}}')).toBe(false)
    expect(isPlaceholder('{{ $.a}}')).toBe(false)
  })
})

describe('hasPlaceholder', () => {
  it('finds a placeholder anywhere in the string', () => {
    expect(hasPlaceholder('x{{$.a}}')).toBe(true)
    expect(hasPlaceholder('gs://{{ $.bucket }}/in')).toBe(true)
    expect(hasPlaceholder('{{$.a}}')).toBe(true)
  })

  it('is false without a well-formed placeholder', () => {
    expect(hasPlaceholder('plain')).toBe(false)
    expect(hasPlaceholder('{{$.}}')).toBe(false)
    expect(hasPlaceholder('{{ a }}')).toBe(false)
  })

  it('keeps no state between calls', () => {
    expect(hasPlaceholder('{{$.a}}')).toBe(true)
    expect(hasPlaceholder('{{$.a}}')).toBe(true)
  })
})
