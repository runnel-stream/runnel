import { cleanup } from '@testing-library/react'
import { afterEach, describe, expect, it, onTestFinished, vi } from 'vitest'
import { parse } from 'yaml'
import { downloadText, MAX_DEPTH, REVOKE_AFTER_MS, toYaml, yamlFileName } from './download'
import { LAYOUT_KEY, type Doc } from './pipelineDoc'

const doc: Doc = {
  apiVersion: 'runnel.stream/v1alpha1',
  kind: 'Pipeline',
  metadata: { name: 'etl', labels: { team: 'data' }, annotations: { [LAYOUT_KEY]: '{"a":{"x":1,"y":2}}' } },
  spec: {
    params: { type: 'object', properties: { day: { type: 'string', default: '2026-12-14' } } },
    nodes: [
      {
        id: 'a',
        image: 'reg.test/a:1',
        config: {
          exp: '1e3',
          yes: 'yes',
          no: 'no',
          date: '2026-12-14',
          octal: '0123',
          nul: 'null',
          tilde: '~',
          multi: 'line one\nline two\n',
          'key: with colon': 'v: too',
          n: 3,
          t: true,
        },
        args: ['--x', '0x10', ''],
      },
    ],
    retention: { afterEnd: '24h', recordBytes: '256Mi' },
  },
}

describe('toYaml', () => {
  it('parses back to the document, every string staying a string', () => {
    const text = toYaml(doc)
    expect(parse(text)).toEqual(doc)
    // Read the same by YAML 1.1 readers (kubectl's): yes, 0123 and dates
    // are quoted.
    expect(parse(text, { version: '1.1' })).toEqual(doc)
    expect(text).toContain('"yes": "yes"')
    expect(text).toContain('"2026-12-14"')
  })

  // The strings some reader once took for something else, every one of
  // them now written double-quoted.
  const tricky = [
    '0O17', '+0o7', '0B101', '0X1F', '+0X1F', '-0O7', '0O_7', '+0O7', '-0o17', '0o17', '0o644', '0x1F', '0b101', '1_000', '.inf', '-.Inf', '.NaN',
    '*a', '*.csv', '**/*.go', '*', '&a', '!tag', '<<', '=', 'yes', 'on', 'Off', 'y', 'N', '~', '', '1:30', '2026-12-14', '0123', '1e3',
    '\r\n  first\r\nsecond  \nthird', '\nleading blank line', 'trailing spaces   ', 'no newline at end', 'x'.repeat(300),
    'a\u0085b', 'a\u2028b', 'a\u2029b', 'a\u0000b', 'a\tb', 'a\u007fb', 'a\u009fb', '\ufeffbom', 'lone \ud800 high', 'lone \udc00 low', 'a\ufffeb', 'a\uffffb', 'end \ud83e', 'emoji 🦀 ok', 'quote " and \\ backslash', '# not a comment', 'k: v', '- item', '[a]', '{a}', '%dir', '@at', '`tick', "'single'", '? q', '|', '>',
  ]

  // A double-quoted scalar on one line: escapes only, no raw quote.
  const quoted = /^"(?:[^"\\]|\\.)*"$/

  function holding(values: Record<string, unknown>): Doc {
    return { ...doc, spec: { nodes: [{ id: 'a', image: 'i', config: values }] } }
  }

  // What a string reads back as: itself, but a lone surrogate (which no
  // YAML escape carries to the Go readers) as U+FFFD.
  const wellFormed = (v: string) => v.replace(/[\ud800-\udbff](?![\udc00-\udfff])|(?<![\ud800-\udbff])[\udc00-\udfff]/g, '\ufffd')

  it.each(tricky.map((v) => [v]))('writes %j double-quoted as a value, a key and a list item, read back the same by YAML 1.2 and 1.1', (v) => {
    const config = { v, [v]: 'k', list: [v] }
    const w = wellFormed(v)
    const expected = { v: w, [w]: 'k', list: [w] }
    const text = toYaml(holding(config))
    const lines = text.split('\n')
    const valueLine = lines.find((l) => /^\s*v: /.test(l))!
    expect(valueLine.replace(/^\s*v: /, '')).toMatch(quoted)
    const itemLine = lines[lines.findIndex((l) => /^\s*list:$/.test(l)) + 1]
    expect(itemLine.replace(/^\s*- /, '')).toMatch(quoted)
    // No block scalar starts anywhere.
    expect(lines.some((l) => /(^|\s)(-|[^\s"]+:|"(?:[^"\\]|\\.)*":) [|>][-+0-9]*$/.test(l))).toBe(false)
    // Printable text only: every control and separator character escaped,
    // and no lone surrogate.
    expect(text.replace(/\n/g, '')).not.toMatch(/[\u0000-\u001f\u007f-\u009f\u2028\u2029\ufeff\ufffe\uffff]/)
    expect(text).not.toMatch(/[\ud800-\udbff](?![\udc00-\udfff])|(?<![\ud800-\udbff])[\udc00-\udfff]/)
    for (const version of ['1.2', '1.1'] as const) {
      const back = parse(text, { version }) as Doc
      expect(back.spec.nodes[0].config).toEqual(expected)
    }
  })

  // The exact form of each character the Go readers are particular
  // about. Verified to load in sigs.k8s.io/yaml v1.6.0 (kubectl's reader)
  // and gopkg.in/yaml.v3 v3.0.1 on 2026-12-14: they refuse a \uD800
  // escape and a raw U+FFFE or U+FFFF, so a change back to either fails
  // here.
  it.each([
    ['lone high surrogate', 'a\ud800b', 'a\ufffdb'],
    ['lone low surrogate', 'a\udc00b', 'a\ufffdb'],
    ['U+FFFE', 'a\ufffeb', 'a\\uFFFEb'],
    ['U+FFFF', 'a\uffffb', 'a\\uFFFFb'],
    ['U+0085', 'a\u0085b', 'a\\u0085b'],
    ['U+2028', 'a\u2028b', 'a\\u2028b'],
    ['U+2029', 'a\u2029b', 'a\\u2029b'],
    ['U+FEFF', 'a\ufeffb', 'a\\uFEFFb'],
    ['NUL', 'a\u0000b', 'a\\u0000b'],
    ['an emoji (a valid pair)', 'a\ud83e\udd80b', 'a\ud83e\udd80b'],
  ])('writes %s exactly as the Go readers take it, in a value and in a key', (_, v, written) => {
    const lines = toYaml(holding({ v, [v]: 'k' })).split('\n')
    expect(lines).toContain(`        v: "${written}"`)
    expect(lines).toContain(`        "${written}": "k"`)
  })

  it('writes a key over 1024 characters in the explicit form', () => {
    const long = 'k'.repeat(1030)
    const nested = 'n'.repeat(1030)
    const dotted = 'a.'.repeat(515)
    const config = { [long]: 'v', [nested]: { a: 1 }, list: [{ [long]: 'x' }], [dotted]: 'q' }
    const text = toYaml(holding(config))
    expect(text).toContain(`\n        ? ${long}\n        : "v"\n`)
    expect(text).toContain(`\n        ? ${nested}\n        :\n          a: 1\n`)
    expect(text).toContain(`\n          - ? ${long}\n            : "x"\n`)
    expect(text).toContain(`\n        ? "${dotted}"\n        : "q"\n`)
    for (const version of ['1.2', '1.1'] as const) expect((parse(text, { version }) as Doc).spec.nodes[0].config).toEqual(config)
  })

  it('writes an array of 200,000 items', () => {
    const big = Array.from({ length: 200_000 }, (_, i) => ({ i }))
    const text = toYaml(holding({ big }))
    expect(text.split('\n').filter((l) => l.includes('- i: ')).length).toBe(200_000)
  })

  it('refuses a document nested deeper than it writes, with a clear error', () => {
    let deep: unknown = 'bottom'
    for (let i = 0; i < MAX_DEPTH + 5; i++) deep = [deep]
    expect(() => toYaml(holding({ deep }))).toThrow('too deeply nested to write as YAML')
    let fine: unknown = 'bottom'
    for (let i = 0; i < MAX_DEPTH - 10; i++) fine = { a: fine }
    expect(() => toYaml(holding({ fine }))).not.toThrow()
  })

  it('leaves plain only keys that are plain words and no boolean or null', () => {
    const text = toYaml(holding({ image: 'x', Y: 'x', NULL: 'x', on: 'x', 'a.b': 'x', 'runnel.stream/layout': 'x', a_b: 'x', 'a-1': 'x', _a: 'x', '1a': 'x' }))
    for (const k of ['image', 'a_b', 'a-1']) expect(text).toMatch(new RegExp(`^\\s*${k}: "x"$`, 'm'))
    for (const k of ['Y', 'NULL', 'on', 'a.b', 'runnel.stream/layout', '_a', '1a']) expect(text).toContain(`"${k}": "x"`)
    expect(text).toMatch(/^apiVersion: "runnel.stream\/v1alpha1"$/m)
    expect(text).toMatch(/^kind: "Pipeline"$/m)
    expect(text).toMatch(/^spec:$/m)
  })

  it('writes numbers as JSON does, read back as the same numbers', () => {
    const numbers = { a: 1, b: -2, c: 1.5, d: 1e21, e: 1e-7, f: 0, g: 123456789012, h: -0.25, i: 2 ** 53, j: 1.7976931348623157e308 }
    const text = toYaml(holding({ ...numbers, t: true, f2: false, z: null, empty: {}, none: [] }))
    expect(text).toContain('d: 1e+21')
    expect(text).toContain('e: 1e-7')
    for (const version of ['1.2', '1.1'] as const) {
      expect((parse(text, { version }) as Doc).spec.nodes[0].config).toEqual({ ...numbers, t: true, f2: false, z: null, empty: {}, none: [] })
    }
  })

  it('writes an object used twice twice, with no anchor or alias', () => {
    const shared = { x: '1', y: [1, 2] }
    const text = toYaml(holding({ a: shared, b: shared, list: [shared, shared] }))
    const outsideQuotes = text.replace(/"(?:[^"\\]|\\.)*"/g, '')
    expect(outsideQuotes).not.toMatch(/[&*!]/)
    expect((parse(text) as Doc).spec.nodes[0].config).toEqual({ a: shared, b: shared, list: [shared, shared] })
  })

  it('never throws, and reads back the same, for 500 random strings', () => {
    const chars = '*&!|>%@`\'"#:-?[]{},~<=\n\t 0oOxXbB_+.eE1'
    // mulberry32: a small seeded generator, the same strings every run.
    let seed = 0x5eed
    const random = () => {
      seed = (seed + 0x6d2b79f5) | 0
      let t = seed
      t = Math.imul(t ^ (t >>> 15), t | 1)
      t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296
    }
    const strings = Array.from({ length: 500 }, () => Array.from({ length: Math.floor(random() * 16) }, () => chars[Math.floor(random() * chars.length)]).join(''))
    const config = { items: strings.map((s) => ({ [s]: s })), values: strings }
    let text = ''
    expect(() => {
      text = toYaml(holding(config))
    }).not.toThrow()
    for (const version of ['1.2', '1.1'] as const) expect((parse(text, { version }) as Doc).spec.nodes[0].config).toEqual(config)
  })

  it('leaves status out', () => {
    const withStatus = { ...doc, status: { phase: 'Ready' } } as Doc
    const back = parse(toYaml(withStatus)) as Record<string, unknown>
    expect(back).toEqual(doc)
    expect(back).not.toHaveProperty('status')
  })

  it('names the file after the pipeline', () => {
    expect(yamlFileName('etl')).toBe('etl.pipeline.yaml')
  })
})

// jsdom's Blob has no text(); FileReader reads it.
function readBlob(b: Blob): Promise<string> {
  return new Promise((resolve, reject) => {
    const r = new FileReader()
    r.onload = () => resolve(String(r.result))
    r.onerror = () => reject(r.error)
    r.readAsText(b)
  })
}

describe('downloadText', () => {
  afterEach(() => {
    cleanup()
    vi.restoreAllMocks()
    Reflect.deleteProperty(URL, 'createObjectURL')
    Reflect.deleteProperty(URL, 'revokeObjectURL')
  })

  it('downloads through a Blob URL and a temporary anchor, then revokes the URL', async () => {
    const created: Blob[] = []
    const create = vi.fn((b: Blob) => {
      created.push(b)
      return 'blob:test/1'
    })
    const revoke = vi.fn()
    Object.assign(URL, { createObjectURL: create, revokeObjectURL: revoke })
    let clicked: HTMLAnchorElement | undefined
    vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function (this: HTMLAnchorElement) {
      clicked = this
      expect(document.body.contains(this)).toBe(true)
    })

    vi.useFakeTimers()
    onTestFinished(() => {
      vi.useRealTimers()
    })
    downloadText('etl.pipeline.yaml', 'a: 1\n')

    expect(clicked?.download).toBe('etl.pipeline.yaml')
    expect(clicked?.href).toBe('blob:test/1')
    expect(document.body.contains(clicked!)).toBe(false)
    expect(created).toHaveLength(1)
    expect(created[0].type).toMatch(/^application\/yaml/)
    expect(revoke).not.toHaveBeenCalled()
    vi.advanceTimersByTime(REVOKE_AFTER_MS - 1)
    expect(revoke).not.toHaveBeenCalled()
    vi.advanceTimersByTime(1)
    expect(revoke).toHaveBeenCalledWith('blob:test/1')
    vi.useRealTimers()
    expect(await readBlob(created[0])).toBe('a: 1\n')
  })
})
