import { describe, expect, it } from 'vitest'
import { decodeLines, maxLineBytes, pageBytes } from './streamLines'

const enc = (s: string) => new TextEncoder().encode(s)

describe('decodeLines', () => {
  it('splits whole lines and holds back an unfinished last one', () => {
    const r = decodeLines(enc('a\nbb\nccc'), 100, { atLineStart: true, final: false })
    expect(r.lines).toEqual([
      { offset: 100, size: 1, text: 'a' },
      { offset: 102, size: 2, text: 'bb' },
    ])
    expect(r.next).toBe(105)
  })

  it('emits the last piece when final', () => {
    expect(decodeLines(enc('a\nccc'), 0, { atLineStart: true, final: true }).lines.at(-1)).toEqual({ offset: 2, size: 3, text: 'ccc' })
  })

  it('skips the partial first piece when not at a line start', () => {
    const r = decodeLines(enc('tail\nx\n'), 50, { atLineStart: false, final: false })
    expect(r.lines).toEqual([{ offset: 55, size: 1, text: 'x' }])
    expect(r.next).toBe(57)
  })

  it('keeps empty lines and a CR as part of the text', () => {
    expect(decodeLines(enc('\n\r\n'), 0, { atLineStart: true, final: false }).lines.map((l) => l.text)).toEqual(['', '\r'])
  })

  it('gives bytes that are not UTF-8 as base64', () => {
    const r = decodeLines(new Uint8Array([0xff, 0xfe, 0x0a]), 0, { atLineStart: true, final: false })
    expect(r.lines[0].text).toBe('base64://4=')
  })

  it('never decodes half a character: a split é waits for the next page', () => {
    const whole = enc('é\n') // c3 a9 0a
    const r = decodeLines(whole.slice(0, 1), 0, { atLineStart: true, final: false })
    expect(r.lines).toEqual([])
    expect(r.next).toBe(0)
    // The next read starts at next and holds the whole character.
    expect(decodeLines(whole, r.next, { atLineStart: true, final: false }).lines).toEqual([{ offset: 0, size: 2, text: 'é' }])
  })

  it('cuts a line of maxLineBytes or more without a newline', () => {
    const r = decodeLines(new Uint8Array(pageBytes).fill(0x61), 0, { atLineStart: true, final: false })
    expect(r.lines).toHaveLength(1)
    expect(r.lines[0].cut).toBe(true)
    expect(r.lines[0].text).toHaveLength(maxLineBytes)
    expect(r.next).toBe(pageBytes)
  })

  it('cuts a long line on a character boundary, never in half a character', () => {
    const bytes = new Uint8Array(maxLineBytes + 1).fill(0x61)
    bytes.set(enc('é'), maxLineBytes - 1) // é's second byte falls past the cut
    const r = decodeLines(bytes, 0, { atLineStart: true, final: true })
    expect(r.lines[0]).toMatchObject({ size: maxLineBytes + 1, cut: true })
    expect(r.lines[0].text).toBe('a'.repeat(maxLineBytes - 1))
  })

  it('cuts a page-long piece that ends inside a character as text, not base64', () => {
    const bytes = new Uint8Array(pageBytes).fill(0x61)
    bytes[pageBytes - 1] = 0xc3 // the first byte of an é whose second is on the next page
    const r = decodeLines(bytes, 0, { atLineStart: true, final: false })
    expect(r.lines[0]).toMatchObject({ size: pageBytes, cut: true })
    expect(r.lines[0].text).toBe('a'.repeat(pageBytes - 1))
    expect(r.next).toBe(pageBytes)
  })

  it('cuts after a whole character that ends the cut, and after three- and four-byte ones', () => {
    for (const ch of ['é', '€', '𝄞']) {
      const c = enc(ch)
      const bytes = new Uint8Array(maxLineBytes).fill(0x61)
      bytes.set(c, maxLineBytes - c.length)
      expect(decodeLines(bytes, 0, { atLineStart: true, final: false }).lines[0].text.endsWith('a' + ch)).toBe(true)
      bytes.set(c.subarray(0, c.length - 1), maxLineBytes - c.length + 1)
      bytes[maxLineBytes - c.length] = 0x61
      expect(decodeLines(bytes, 0, { atLineStart: true, final: false }).lines[0].text).toBe('a'.repeat(maxLineBytes - c.length + 1))
    }
  })

  it('returns nothing and consumes all when no newline follows a mid-line start', () => {
    const r = decodeLines(enc('abc'), 10, { atLineStart: false, final: false })
    expect(r).toEqual({ lines: [], next: 13 })
  })
})
