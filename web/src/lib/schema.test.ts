import { describe, expect, it } from 'vitest'
import sensitiveCases from '../../../internal/params/testdata/sensitive_cases.json'
import { containsSensitive, enumTitle, fits, hintOf, MAX_DEPTH, modelOf, pointer, type FieldModel } from './schema'

const one = (prop: unknown, required = false): FieldModel => {
  const m = modelOf({ type: 'object', required: required ? ['f'] : [], properties: { f: prop } })
  if (!m) throw new Error('no model')
  return m[0]
}

describe('modelOf', () => {
  it('is null for anything that is not an object schema with properties', () => {
    for (const s of [null, undefined, 1, 'x', true, [], {}, { type: 'string' }, { type: 'object' }, { properties: [] }, { type: 'array', properties: { a: {} } }]) {
      expect(modelOf(s)).toBeNull()
    }
  })

  it('reads scalar kinds, titles, descriptions, defaults and required', () => {
    const m = modelOf({
      type: 'object',
      required: ['url'],
      properties: {
        url: { type: 'string', title: 'URL', description: 'Where to send.' },
        timeout: { type: 'number', default: 5 },
        retries: { type: 'integer' },
        follow: { type: 'boolean' },
      },
    })
    expect(m).toEqual([
      { key: 'url', path: '/url', kind: 'string', title: 'URL', description: 'Where to send.', required: true, sensitive: false, holdsSensitive: false },
      { key: 'timeout', path: '/timeout', kind: 'number', title: 'timeout', required: false, sensitive: false, holdsSensitive: false, default: 5 },
      { key: 'retries', path: '/retries', kind: 'integer', title: 'retries', required: false, sensitive: false, holdsSensitive: false },
      { key: 'follow', path: '/follow', kind: 'boolean', title: 'follow', required: false, sensitive: false, holdsSensitive: false },
    ])
  })

  it('reads enums, sensitive fields and arrays', () => {
    expect(one({ type: 'string', enum: ['GET', 'POST'] })).toMatchObject({ kind: 'enum', enum: ['GET', 'POST'] })
    expect(one({ type: 'string', 'x-sensitive': true })).toMatchObject({ kind: 'string', sensitive: true })
    expect(one({ 'x-sensitive': true })).toMatchObject({ kind: 'string', sensitive: true })
    const arr = one({ type: 'array', items: { type: 'string' } })
    expect(arr.kind).toBe('array')
    expect(arr.items).toMatchObject({ kind: 'string', path: '/f/-' })
    const objs = one({ type: 'array', items: { type: 'object', properties: { name: { type: 'string' } } } })
    expect(objs.items?.kind).toBe('object')
    expect(objs.items?.fields?.[0]).toMatchObject({ key: 'name', path: '/f/-/name', kind: 'string' })
  })

  it('reads nested objects with escaped pointers', () => {
    const m = modelOf({ type: 'object', properties: { 'a/b': { type: 'object', required: ['c~d'], properties: { 'c~d': { type: 'string' } } } } })
    expect(m?.[0]).toMatchObject({ key: 'a/b', path: '/a~1b', kind: 'object' })
    expect(m?.[0].fields?.[0]).toMatchObject({ key: 'c~d', path: '/a~1b/c~0d', required: true })
  })

  it('reads a oneOf of objects told apart by a const property', () => {
    const f = one({
      type: 'object',
      oneOf: [
        { title: 'Basic', type: 'object', properties: { kind: { const: 'basic' }, user: { type: 'string' } } },
        { type: 'object', properties: { kind: { const: 'token' }, token: { type: 'string', 'x-sensitive': true } } },
      ],
    })
    expect(f.kind).toBe('oneOf')
    expect(f.options?.map((o) => o.title)).toEqual(['Basic', 'token'])
    expect(f.options?.[0].const).toEqual({ kind: 'basic' })
    expect(f.options?.[0].fields.map((x) => x.key)).toEqual(['user'])
    expect(f.options?.[1].fields[0]).toMatchObject({ key: 'token', path: '/f/token', sensitive: true })
  })

  it('falls back to json for shapes the form cannot draw', () => {
    const shapes: unknown[] = [
      { $ref: '#/definitions/x' },
      { allOf: [{ type: 'string' }] },
      { anyOf: [{ type: 'string' }, { type: 'number' }] },
      { type: 'object', patternProperties: { '^x': { type: 'string' } } },
      { type: 'object', properties: { a: { type: 'string' } }, additionalProperties: { type: 'string' } },
      { type: 'array', items: [{ type: 'string' }, { type: 'number' }] },
      { type: 'array', prefixItems: [{ type: 'string' }] },
      { type: 'array' },
      { oneOf: [{ type: 'string' }, { type: 'number' }] },
      { oneOf: [{ type: 'object', properties: { a: { type: 'string' } } }, { type: 'object', properties: { b: { type: 'string' } } }] },
      { oneOf: [{ type: 'object', properties: { k: { const: 'a' } } }, { type: 'object', properties: { k: { const: 'a' } } }] },
      { type: ['string', 'null'] },
      { type: 'object' },
      { const: 'x' },
      {},
      true,
      null,
      7,
    ]
    for (const s of shapes) expect(one(s).kind, JSON.stringify(s)).toBe('json')
    // additionalProperties as a boolean is fine
    expect(one({ type: 'object', properties: { a: { type: 'string' } }, additionalProperties: false }).kind).toBe('object')
  })

  it('falls back to json below the depth limit', () => {
    let s: Record<string, unknown> = { type: 'string' }
    for (let i = 0; i <= MAX_DEPTH; i++) s = { type: 'object', properties: { n: s } }
    // Root fields sit at depth 1; the string sits at depth MAX_DEPTH + 1.
    let f = modelOf(s)?.[0]
    let depth = 1
    while (f && f.kind === 'object') {
      f = f.fields?.[0]
      depth++
    }
    expect(depth).toBe(MAX_DEPTH + 1)
    expect(f?.kind).toBe('json')
  })

  it('never throws on hostile schemas and never touches prototypes', () => {
    const cyclic: Record<string, unknown> = { type: 'object' }
    cyclic.properties = { self: cyclic }
    const huge = { type: 'string', enum: Array.from({ length: 100_000 }, (_, i) => `v${i}`) }
    const hostile: unknown[] = [
      cyclic,
      { type: 'object', properties: { a: huge } },
      { type: 'object', properties: { a: { type: 'string' } }, required: 'a' },
      { type: 'object', properties: { a: { type: 'string' } }, required: [1, null, {}] },
      { type: 'object', properties: { a: { type: 'object', properties: 'x' } } },
      { type: 'object', properties: { a: { type: 'array', items: null } } },
      { type: 'object', properties: { a: { oneOf: 'x' } } },
      { type: 'object', properties: { a: { oneOf: [null, 1, []] } } },
      { type: 'object', properties: { a: { enum: [{}, []] } } },
      { type: 'object', properties: { a: { title: 5, description: {} } } },
      JSON.parse('{"type":"object","properties":{"__proto__":{"type":"string","default":"x"},"constructor":{"type":"object","properties":{"prototype":{"type":"string"}}}},"required":["__proto__","toString"]}'),
      JSON.parse('{"type":"object","properties":{"a":{"oneOf":[{"type":"object","properties":{"__proto__":{"const":"p"},"polluted":{"type":"string"}}},{"type":"object","properties":{"__proto__":{"const":"q"}}}]}}}'),
    ]
    for (const s of hostile) expect(() => modelOf(s)).not.toThrow()
    expect(({} as Record<string, unknown>).polluted).toBeUndefined()
    expect(Object.prototype).not.toHaveProperty('polluted')
    expect(Object.prototype).not.toHaveProperty('type')

    const proto = modelOf(hostile[10])!
    expect(proto.map((f) => f.key)).toEqual(['__proto__', 'constructor'])
    expect(proto[0]).toMatchObject({ kind: 'string', required: true, path: '/__proto__' })
    expect(proto[1]).toMatchObject({ kind: 'object', required: false })

    const opt = modelOf(hostile[11])![0]
    expect(opt.kind).toBe('oneOf')
    expect(Object.hasOwn(opt.options![0].const!, '__proto__')).toBe(true)
    expect(Object.getOwnPropertyDescriptor(opt.options![0].const!, '__proto__')?.value).toBe('p')

    expect(one(huge).kind).not.toBe('enum')
    expect(modelOf(cyclic)?.[0].kind).toBe('object')
  })
})

describe('pointer', () => {
  it('escapes ~ and / per RFC 6901', () => {
    expect(pointer('', 'a')).toBe('/a')
    expect(pointer('/a', 'b/c~d')).toBe('/a/b~1c~0d')
    expect(pointer('/a', 0)).toBe('/a/0')
  })
})

describe('containsSensitive', () => {
  const m = { 'x-sensitive': true }
  it('finds a marker anywhere a schema can sit', () => {
    expect(containsSensitive(m)).toBe(true)
    expect(containsSensitive({ properties: { a: m } })).toBe(true)
    expect(containsSensitive({ items: m })).toBe(true)
    expect(containsSensitive({ items: [{}, m] })).toBe(true)
    expect(containsSensitive({ prefixItems: [m] })).toBe(true)
    expect(containsSensitive({ additionalProperties: m })).toBe(true)
    expect(containsSensitive({ patternProperties: { x: m } })).toBe(true)
    for (const k of ['oneOf', 'anyOf', 'allOf']) expect(containsSensitive({ [k]: [{}, m] })).toBe(true)
    for (const k of ['if', 'then', 'else', 'not']) expect(containsSensitive({ [k]: m })).toBe(true)
    for (const k of ['$defs', 'definitions', 'dependentSchemas']) expect(containsSensitive({ [k]: { a: m } })).toBe(true)
    expect(containsSensitive(JSON.parse('{"properties":{"__proto__":{"x-sensitive":true}}}'))).toBe(true)
  })

  it('counts an unresolved $ref and an over-large schema as sensitive', () => {
    expect(containsSensitive({ properties: { a: { $ref: '#/x' } } })).toBe(true)
    let deep: Record<string, unknown> = {}
    for (let i = 0; i < 40; i++) deep = { properties: { a: deep } }
    expect(containsSensitive(deep)).toBe(true)
    const wide = { properties: Object.fromEntries(Array.from({ length: 3000 }, (_, i) => [`p${i}`, {}])) }
    expect(containsSensitive(wide)).toBe(true)
  })

  it('is false for plain schemas and never throws', () => {
    expect(containsSensitive({ type: 'object', properties: { a: { type: 'string', 'x-sensitive': false } }, items: 3 })).toBe(false)
    // Every key but instance data is walked: even a marker under an odd
    // key counts (the safe side).
    expect(containsSensitive({ description: { 'x-sensitive': true } })).toBe(true)
    const cyclic: Record<string, unknown> = {}
    cyclic.properties = { self: cyclic }
    for (const s of [null, 1, 'x', [], cyclic, { properties: null, items: 'x', oneOf: {} }]) expect(() => containsSensitive(s)).not.toThrow()
  })

  it('marks fields whose schema holds a marker', () => {
    const f = modelOf({ type: 'object', properties: { auth: { type: 'object', additionalProperties: { type: 'string' }, properties: { token: m } }, plain: { type: 'string' } } })!
    expect(f[0]).toMatchObject({ kind: 'json', sensitive: false, holdsSensitive: true })
    expect(f[1].holdsSensitive).toBe(false)
  })
})

describe('containsSensitive over any keyword', () => {
  const m = { 'x-sensitive': true }
  it.each(['unevaluatedProperties', 'unevaluatedItems', 'additionalItems', 'contains', 'x-made-up'])('finds a marker under %s', (k) => {
    expect(containsSensitive({ [k]: m })).toBe(true)
    expect(containsSensitive({ [k]: [{}, m] })).toBe(true)
  })

  it('finds a marker under draft-07 dependencies and nested unknown keywords', () => {
    expect(containsSensitive({ dependencies: { a: m } })).toBe(true)
    expect(containsSensitive({ 'x-wrap': { deeper: [{ inner: m }] } })).toBe(true)
  })

  it('walks instance data too: a marker-looking key there counts (the safe side)', () => {
    for (const k of ['default', 'examples', 'enum', 'const']) {
      expect(containsSensitive({ [k]: { 'x-sensitive': true } }), k).toBe(true)
      expect(containsSensitive({ [k]: [{ 'x-sensitive': true }] }), k).toBe(true)
      expect(containsSensitive({ [k]: { $ref: '#/x' } }), k).toBe(true)
    }
  })

  it.each(['default', 'enum', 'const', 'examples'])('walks a property named %s', (name) => {
    for (const map of ['properties', 'patternProperties', '$defs']) {
      expect(containsSensitive({ [map]: { [name]: m } }), map).toBe(true)
    }
  })

  it('does not trip its caps on a plain large schema', () => {
    const props = Object.fromEntries(Array.from({ length: 1000 }, (_, i) => [`p${i}`, { type: ['string', 'null'] }]))
    expect(containsSensitive({ type: 'object', properties: props })).toBe(false)
  })

  it('stops, as sensitive, after too many array elements', () => {
    expect(containsSensitive({ examples: Array.from({ length: 60_000 }, () => 1) })).toBe(true)
  })

  it('marks a field whose marker sits under unevaluatedProperties', () => {
    const f = modelOf({ type: 'object', properties: { o: { type: 'object', unevaluatedProperties: m } } })![0]
    expect(f).toMatchObject({ kind: 'json', holdsSensitive: true })
  })
})

describe('containsSensitive on deep arrays', () => {
  const nest = (n: number): unknown => {
    let v: unknown = []
    for (let i = 1; i < n; i++) v = [v]
    return v
  }

  it('answers true, without throwing, for 20,000 nested arrays', () => {
    expect(() => containsSensitive({ examples: nest(20_000) })).not.toThrow()
    expect(containsSensitive({ examples: nest(20_000) })).toBe(true)
  })

  it('answers true, without throwing, for 30 objects each holding 1,500 nested arrays', () => {
    let s: Record<string, unknown> = {}
    for (let i = 0; i < 30; i++) s = { a: nest(1500), b: s }
    expect(() => containsSensitive(s)).not.toThrow()
    expect(containsSensitive(s)).toBe(true)
  })

  it('allows 64 nested arrays and stops at 65', () => {
    expect(containsSensitive({ examples: nest(64) })).toBe(false)
    expect(containsSensitive({ examples: nest(65) })).toBe(true)
  })

  it('lets modelOf mark a field whose examples nest 20,000 deep, without throwing', () => {
    const schema = { type: 'object', properties: { a: { type: 'string', examples: nest(20_000) }, b: { type: ['string', 'null'] } } }
    expect(() => modelOf(schema)).not.toThrow()
    const m = modelOf(schema)!
    expect(m[0]).toMatchObject({ kind: 'string', holdsSensitive: true })
    expect(m[1].holdsSensitive).toBe(false)
  })
})

// The marks of the form, as the pointers of Go's params.SensitivePaths:
// an array's items are "*", and so is a key "*" (Go's "*" covers both).
function formMarks(fields: FieldModel[], base: string): string[] {
  const key = (k: string) => k.replace(/~/g, '~0').replace(/\//g, '~1')
  const marks: string[] = []
  const visit = (f: FieldModel, path: string) => {
    if (f.sensitive) marks.push(path)
    for (const c of f.fields ?? []) visit(c, `${path}/${key(c.key)}`)
    for (const o of f.options ?? []) for (const c of o.fields) visit(c, `${path}/${key(c.key)}`)
    if (f.items) visit(f.items, `${path}/*`)
  }
  for (const f of fields) visit(f, `${base}/${key(f.key)}`)
  return marks.sort()
}

// The cases internal/params' Go tests read too: Go masks at least what
// the form marks (checked there); here, the form marks exactly formMarks.
describe('sensitive marks agree with Go', () => {
  it('has the shared cases', () => {
    expect(sensitiveCases.length).toBeGreaterThanOrEqual(12)
  })
  for (const c of sensitiveCases) {
    it(c.name, () => {
      const m = modelOf(c.schema) ?? []
      expect(formMarks(m, '')).toEqual([...c.formMarks].sort())
    })
  }
})

describe('modelOf hints', () => {
  it('reads x-lang and format textarea on strings', () => {
    expect(one({ type: 'string', 'x-lang': 'sql' })).toMatchObject({ kind: 'string', lang: 'sql' })
    expect(one({ type: 'string', 'x-lang': 'javascript' })).toMatchObject({ kind: 'string', lang: 'javascript' })
    expect(one({ type: 'string', 'x-lang': 'json' })).toMatchObject({ kind: 'string', lang: 'json' })
    expect(one({ type: 'string', 'x-lang': 'text' })).toMatchObject({ kind: 'string', lang: 'text' })
    expect(one({ type: 'string', format: 'textarea' })).toMatchObject({ kind: 'string', lang: 'text' })
    // An unknown language is plain multiline text; a non-string is ignored.
    expect(one({ type: 'string', 'x-lang': 'cobol' })).toMatchObject({ kind: 'string', lang: 'text' })
    expect(one({ type: 'string', 'x-lang': 7 })).not.toHaveProperty('lang')
    expect(one({ type: 'string' })).not.toHaveProperty('lang')
    // The older editor hint of the js and python rills is read too.
    expect(one({ type: 'string', 'x-runnel-editor': 'javascript' })).toMatchObject({ lang: 'javascript' })
    expect(one({ type: 'string', 'x-runnel-editor': 'python' })).toMatchObject({ lang: 'text' })
    // A sensitive string stays a password input.
    expect(one({ type: 'string', 'x-lang': 'sql', 'x-sensitive': true })).not.toHaveProperty('lang')
  })

  it('reads number bounds', () => {
    expect(one({ type: 'integer', minimum: 0, maximum: 255 })).toMatchObject({ minimum: 0, maximum: 255 })
    expect(one({ type: 'number', minimum: 'x' })).not.toHaveProperty('minimum')
  })

  it('reads x-enumTitles as a parallel array or a value map', () => {
    expect(one({ enum: ['a', 'b', 'c'], 'x-enumTitles': ['A', 7, 'C'] })).toMatchObject({ enumTitles: ['A', undefined, 'C'] })
    expect(one({ enum: ['a', 'b', 'c'], 'x-enumTitles': { a: 'A', b: 'B', constructor: 'no' } })).toMatchObject({ enumTitles: ['A', 'B', undefined] })
    // The object form only when every choice is a string.
    expect(one({ enum: ['a', 1, true], 'x-enumTitles': { a: 'A', 1: 'One' } })).not.toHaveProperty('enumTitles')
    expect(one({ enum: ['a'], 'x-enumTitles': 'A' })).not.toHaveProperty('enumTitles')
  })

  it('reads x-key on an array of objects', () => {
    const f = one({ type: 'array', 'x-key': 'port', items: { type: 'object', properties: { port: { type: 'string' } } } })
    expect(f).toMatchObject({ kind: 'array', itemKey: 'port' })
    expect(one({ type: 'array', 'x-key': 3, items: { type: 'string' } })).not.toHaveProperty('itemKey')
    // Only a non-sensitive scalar property of an object item.
    expect(one({ type: 'array', 'x-key': 'port', items: { type: 'string' } })).not.toHaveProperty('itemKey')
    expect(one({ type: 'array', 'x-key': 'nope', items: { type: 'object', properties: { port: { type: 'string' } } } })).not.toHaveProperty('itemKey')
    expect(one({ type: 'array', 'x-key': 't', items: { type: 'object', properties: { t: { type: 'string', 'x-sensitive': true } } } })).not.toHaveProperty('itemKey')
    expect(one({ type: 'array', 'x-key': 't', items: { type: 'object', properties: { t: { enum: ['a'], 'x-sensitive': true } } } })).not.toHaveProperty('itemKey')
    expect(one({ type: 'array', 'x-key': 't', items: { type: 'object', properties: { t: { type: 'object', properties: { a: { type: 'string' } } } } } })).not.toHaveProperty('itemKey')
    expect(one({ type: 'array', 'x-key': 'n', items: { type: 'object', properties: { n: { type: 'integer' } } } })).toMatchObject({ itemKey: 'n' })
  })

  it('reads a map: an object of only scalar or enum additionalProperties', () => {
    const f = one({ type: 'object', additionalProperties: { enum: ['seq', 'int'], 'x-enumTitles': ['Sequence', 'Integer'] } })
    expect(f).toMatchObject({ kind: 'map', values: { kind: 'enum', enum: ['seq', 'int'], enumTitles: ['Sequence', 'Integer'], path: '/f/-' } })
    expect(one({ additionalProperties: { type: 'string' } })).toMatchObject({ kind: 'map', values: { kind: 'string' } })
    expect(one({ type: 'object', properties: {}, additionalProperties: { type: 'integer' } })).toMatchObject({ kind: 'map', values: { kind: 'integer' } })
    for (const s of [
      { type: 'object', additionalProperties: { type: 'object', properties: { a: { type: 'string' } } } },
      { type: 'object', additionalProperties: { type: 'array', items: { type: 'string' } } },
      { type: 'object', additionalProperties: {} },
      { type: 'object', additionalProperties: { type: 'string', 'x-sensitive': true } },
      { type: 'object', properties: { a: { type: 'string' } }, additionalProperties: { type: 'string' } },
      { type: 'object', additionalProperties: { type: 'string' }, 'x-sensitive': true },
      { type: 'object', additionalProperties: { type: 'string' }, patternProperties: { x: {} } },
    ]) {
      expect(one(s).kind, JSON.stringify(s)).toBe('json')
    }
  })
})

describe('fits a map', () => {
  it('holds an object whose every value fits the values field', () => {
    const f = one({ type: 'object', additionalProperties: { enum: ['seq', 'int'] } })
    expect(fits(f, { a: 'seq', b: 'int' })).toBe(true)
    expect(fits(f, {})).toBe(true)
    expect(fits(f, { a: 'other' })).toBe(false)
    expect(fits(f, ['seq'])).toBe(false)
  })
})

describe('hintOf', () => {
  it('says a number range', () => {
    expect(hintOf(one({ type: 'integer', minimum: 0, maximum: 255 }))).toBe('0 to 255')
    expect(hintOf(one({ type: 'integer', minimum: 0 }))).toBe('At least 0')
    expect(hintOf(one({ type: 'number', maximum: 600000 }))).toBe('At most 600000')
    expect(hintOf(one({ type: 'number' }))).toBeUndefined()
  })

  it('says the default of a select by its title, never a raw pattern', () => {
    expect(hintOf(one({ enum: ['ndjson', 'csv'], default: 'ndjson', 'x-enumTitles': ['NDJSON', 'CSV'] }))).toBe('Default: NDJSON')
    expect(hintOf(one({ enum: ['a', 'b'], default: 'b' }))).toBe('Default: b')
    expect(hintOf(one({ enum: ['a', 'b'], default: 'z' }))).toBeUndefined()
    expect(hintOf(one({ type: 'string', pattern: '^[a-z]+$' }))).toBeUndefined()
    expect(hintOf(one({ type: 'string', default: 'x' }))).toBeUndefined()
  })
})

describe('enumTitle', () => {
  it('is the title of a choice, else the raw value', () => {
    const f = one({ enum: ['a', 'b', null], 'x-enumTitles': ['A'] })
    expect(enumTitle(f, 0)).toBe('A')
    expect(enumTitle(f, 1)).toBe('b')
    expect(enumTitle(f, 2)).toBe('null')
  })
})
