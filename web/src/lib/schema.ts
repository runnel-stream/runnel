// The form model of a rill's config schema (JSON Schema): a field per
// property that the form knows how to draw, and a JSON editor ('json')
// for every shape it does not. Nothing is compiled or checked here: the
// server validates configs (POST api/rills/{name}/{version}/validate).
//
// Schemas are written by rill authors and so are untrusted data: modelOf
// takes any JSON value (or any JS value), never throws, never follows a
// $ref, stops at MAX_DEPTH, and reads only own properties.

import { isPlaceholder } from './placeholder'

export type FieldKind = 'string' | 'number' | 'integer' | 'boolean' | 'enum' | 'array' | 'object' | 'map' | 'oneOf' | 'json'

// The language of a multiline string (x-lang): 'text' is plain multiline
// text.
export type CodeLang = 'sql' | 'javascript' | 'json' | 'text'

// A problem the server found in a config: path is a JSON Pointer into it
// ("" for the config itself).
export interface ConfigError {
  path: string
  message: string
}

export interface OneOfOption {
  title: string
  fields: FieldModel[]
  // The option's const properties (null-prototype): what tells it apart.
  const?: Record<string, unknown>
}

export interface FieldModel {
  key: string
  // JSON Pointer of the value; an array's items use "-" for the index.
  path: string
  kind: FieldKind
  title: string
  description?: string
  required: boolean
  // sensitive: this field itself is marked x-sensitive.
  sensitive: boolean
  // holdsSensitive: the field is marked, or its schema holds a marker
  // somewhere below (containsSensitive). A JSON editor for such a value
  // stays closed until asked.
  holdsSensitive: boolean
  enum?: unknown[]
  // enumTitles: the label of each enum choice, by index (x-enumTitles);
  // undefined where the schema gives none.
  enumTitles?: (string | undefined)[]
  default?: unknown
  // lang: a string edited as multiline text or code (x-lang, or format
  // textarea).
  lang?: CodeLang
  minimum?: number
  maximum?: number
  items?: FieldModel
  // itemKey: the item property that names an array's item in its header
  // (x-key).
  itemKey?: string
  // values: the field of a map's every value.
  values?: FieldModel
  fields?: FieldModel[]
  options?: OneOfOption[]
}

// Fields nested deeper than this are edited as JSON. Root properties are
// at depth 1.
export const MAX_DEPTH = 6

// An enum with more choices than this is not a select.
export const MAX_ENUM = 500

// Keywords whose meaning the form cannot draw: a property using any of
// them is edited as JSON.
const opaque = ['$ref', '$dynamicRef', 'allOf', 'anyOf', 'not', 'if', 'then', 'else', 'patternProperties', 'prefixItems', 'dependentSchemas', 'unevaluatedProperties']

export const isRecord = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v)

// own reads key of o only when o has it itself (never from a prototype).
export function own(o: unknown, key: string): unknown {
  return isRecord(o) && Object.hasOwn(o, key) ? o[key] : undefined
}

const isScalar = (v: unknown) => v === null || typeof v === 'string' || typeof v === 'number' || typeof v === 'boolean'

// pointer is the JSON Pointer (RFC 6901) of key under parent.
export function pointer(parent: string, key: string | number): string {
  return `${parent}/${String(key).replace(/~/g, '~0').replace(/\//g, '~1')}`
}

// The bounds of containsSensitive's walk: past any, a schema counts as
// holding a sensitive field. Nodes and depth count objects only (not
// arrays), so a plain large schema stays under them; arrays are bounded
// on their own, by how deep they nest between two objects and by their
// elements in total.
const SENSITIVE_WALK_NODES = 2000
const SENSITIVE_WALK_DEPTH = 32
const SENSITIVE_WALK_ARRAY_NESTING = 64
const SENSITIVE_WALK_ELEMENTS = 50_000

// containsSensitive reports whether schema, or anything below it, holds
// x-sensitive: true. It visits every own enumerable value that is an
// object or an array, under every key with no exceptions: no keyword can
// hide a marked subschema, and no property name (a property may be called
// default or enum) is skipped. A marker-looking key inside instance data
// (a default, an example) also counts: the safe side, costing one click.
// An unresolved $ref or $dynamicRef anywhere counts as sensitive (it could
// point at one), and so does a schema too large or deep to walk, or one
// whose walk throws (a stack overflow on a shape no cap foresaw). Own
// properties only; cycles are walked once; never throws.
export function containsSensitive(schema: unknown): boolean {
  try {
    return walkSensitive(schema)
  } catch {
    return true
  }
}

function walkSensitive(schema: unknown): boolean {
  const seen = new Set<object>()
  let nodes = 0
  let elements = 0
  // depth counts objects; nesting counts arrays since the last object.
  const walk = (v: unknown, depth: number, nesting: number): boolean => {
    if (typeof v !== 'object' || v === null || seen.has(v)) return false
    seen.add(v)
    if (Array.isArray(v)) {
      if (nesting + 1 > SENSITIVE_WALK_ARRAY_NESTING) return true
      elements += v.length
      if (elements > SENSITIVE_WALK_ELEMENTS) return true
      return v.some((x) => walk(x, depth, nesting + 1))
    }
    if (++nodes > SENSITIVE_WALK_NODES || depth > SENSITIVE_WALK_DEPTH) return true
    const o = v as Record<string, unknown>
    if (own(o, 'x-sensitive') === true || Object.hasOwn(o, '$ref') || Object.hasOwn(o, '$dynamicRef')) return true
    return Object.keys(o).some((k) => walk(o[k], depth + 1, 0))
  }
  return walk(schema, 0, 0)
}

// modelOf is the fields of an object schema's properties, or null when
// schema is not an object schema with at least one property.
export function modelOf(schema: unknown): FieldModel[] | null {
  if (!isObjectSchema(schema)) return null
  return fieldsOf(schema, '', 1)
}

function isObjectSchema(s: unknown): s is Record<string, unknown> {
  if (!isRecord(s)) return false
  const type = own(s, 'type')
  if (type !== undefined && type !== 'object') return false
  const props = own(s, 'properties')
  return isRecord(props) && Object.keys(props).length > 0
}

function fieldsOf(schema: Record<string, unknown>, base: string, depth: number): FieldModel[] {
  const props = own(schema, 'properties') as Record<string, unknown>
  const req = own(schema, 'required')
  const required = new Set(Array.isArray(req) ? req.filter((r): r is string => typeof r === 'string') : [])
  return Object.keys(props).map((key) => fieldOf(key, props[key], pointer(base, key), required.has(key), depth))
}

function fieldOf(key: string, prop: unknown, path: string, required: boolean, depth: number): FieldModel {
  const title = own(prop, 'title')
  const description = own(prop, 'description')
  const field: FieldModel = {
    key,
    path,
    kind: 'json',
    title: typeof title === 'string' && title.trim() ? title : key,
    required,
    sensitive: own(prop, 'x-sensitive') === true,
    holdsSensitive: containsSensitive(prop),
  }
  if (typeof description === 'string' && description) field.description = description
  if (!isRecord(prop)) return field
  if (Object.hasOwn(prop, 'default')) field.default = prop.default
  if (depth > MAX_DEPTH) return field
  Object.assign(field, shapeOf(prop, path, depth, field.sensitive))
  Object.assign(field, hintsOf(prop, field))
  return field
}

const langs: readonly string[] = ['sql', 'javascript', 'json', 'text']

// hintsOf is what a field's kind reads from the schema's annotations
// besides its shape: x-lang (or the older x-runnel-editor, or format
// textarea), number bounds, x-enumTitles and x-key. Each is set only when
// the schema gives it.
function hintsOf(prop: Record<string, unknown>, field: FieldModel): Partial<FieldModel> {
  const out: Partial<FieldModel> = {}
  if (field.kind === 'string' && !field.sensitive) {
    const lang = own(prop, 'x-lang') ?? own(prop, 'x-runnel-editor')
    if (typeof lang === 'string') out.lang = (langs.includes(lang) ? lang : 'text') as CodeLang
    else if (own(prop, 'format') === 'textarea') out.lang = 'text'
  }
  if (field.kind === 'number' || field.kind === 'integer') {
    const min = own(prop, 'minimum')
    const max = own(prop, 'maximum')
    if (typeof min === 'number' && Number.isFinite(min)) out.minimum = min
    if (typeof max === 'number' && Number.isFinite(max)) out.maximum = max
  }
  if (field.kind === 'enum' && field.enum) {
    const titles = enumTitlesOf(own(prop, 'x-enumTitles'), field.enum)
    if (titles) out.enumTitles = titles
  }
  if (field.kind === 'array') {
    // Only a scalar property of an object item that holds nothing
    // sensitive: a summary is on the page and names the item's group.
    const key = own(prop, 'x-key')
    const named = typeof key === 'string' ? field.items?.fields?.find((f) => f.key === key) : undefined
    if (field.items?.kind === 'object' && named && !named.holdsSensitive && ['string', 'number', 'integer', 'enum'].includes(named.kind)) out.itemKey = key as string
  }
  return out
}

// enumTitlesOf reads x-enumTitles: an array parallel to the enum, or (when
// every choice is a string) an object of choice to title. Titles that are not text are none.
function enumTitlesOf(titles: unknown, choices: unknown[]): (string | undefined)[] | undefined {
  const text = (t: unknown) => (typeof t === 'string' && t.trim() ? t : undefined)
  if (Array.isArray(titles)) return choices.map((_, i) => text(titles[i]))
  if (isRecord(titles) && choices.every((c) => typeof c === 'string')) return choices.map((c) => text(own(titles, c as string)))
  return undefined
}

// enumTitle is the label of an enum field's choice i: its title, else the
// choice as text.
export function enumTitle(field: FieldModel, i: number): string {
  return field.enumTitles?.[i] ?? String(field.enum?.[i])
}

// hintOf is what a field's help line says after its description, before
// the server has checked anything: a number's range, a select's default.
// A pattern is never shown: the description says it in words.
export function hintOf(field: FieldModel): string | undefined {
  if (field.kind === 'number' || field.kind === 'integer') {
    const { minimum: lo, maximum: hi } = field
    if (lo !== undefined && hi !== undefined) return `${lo} to ${hi}`
    if (lo !== undefined) return `At least ${lo}`
    if (hi !== undefined) return `At most ${hi}`
    return undefined
  }
  if (field.kind === 'enum' && !field.sensitive && field.default !== undefined) {
    const i = (field.enum ?? []).findIndex((c) => Object.is(c, field.default))
    return i >= 0 ? `Default: ${enumTitle(field, i)}` : undefined
  }
  return undefined
}

// shapeOf is the kind of a property and what that kind needs; {} leaves
// the field a json one.
function shapeOf(prop: Record<string, unknown>, path: string, depth: number, sensitive: boolean): Partial<FieldModel> {
  if (opaque.some((k) => Object.hasOwn(prop, k))) return {}
  if (isRecord(own(prop, 'additionalProperties'))) return mapOf(prop, path, depth, sensitive)
  if (Object.hasOwn(prop, 'const')) return {}
  const type = own(prop, 'type')
  const en = own(prop, 'enum')
  if (Array.isArray(en)) {
    if (en.length > 0 && en.length <= MAX_ENUM && en.every(isScalar)) return { kind: 'enum', enum: en.slice() }
    return {}
  }
  if (Object.hasOwn(prop, 'oneOf')) {
    if (sensitive || (type !== undefined && type !== 'object') || Object.hasOwn(prop, 'properties')) return {}
    const options = optionsOf(own(prop, 'oneOf'), path, depth)
    return options ? { kind: 'oneOf', options } : {}
  }
  if (sensitive && type === undefined) return { kind: 'string' }
  switch (type) {
    case 'string':
    case 'number':
    case 'integer':
    case 'boolean':
      return { kind: type }
    case 'array': {
      if (sensitive) return {}
      const items = own(prop, 'items')
      if (!isRecord(items)) return {}
      const item = fieldOf('', items, `${path}/-`, true, depth + 1)
      if (item.kind === 'json') return {}
      return { kind: 'array', items: item }
    }
    case 'object':
    case undefined:
      if (sensitive || !isObjectSchema(prop)) return {}
      return { kind: 'object', fields: fieldsOf(prop, path, depth + 1) }
    default:
      return {}
  }
}

// mapOf is a map field: an object with no properties whose
// additionalProperties are each a scalar or an enum, edited as keys and
// values. Values that hold a sensitive marker stay JSON (behind the
// reveal), and so does every other shape.
function mapOf(prop: Record<string, unknown>, path: string, depth: number, sensitive: boolean): Partial<FieldModel> {
  const type = own(prop, 'type')
  if (sensitive || (type !== undefined && type !== 'object')) return {}
  const props = own(prop, 'properties')
  if (props !== undefined && !(isRecord(props) && Object.keys(props).length === 0)) return {}
  const ap = own(prop, 'additionalProperties')
  if (containsSensitive(ap)) return {}
  const values = fieldOf('', ap, `${path}/-`, true, depth + 1)
  if (!['string', 'number', 'integer', 'boolean', 'enum'].includes(values.kind)) return {}
  return { kind: 'map', values }
}

// optionsOf is the options of a oneOf whose every member is an object
// schema with properties and a const property under one shared name, with
// a different value in each; null for any other oneOf.
function optionsOf(oneOf: unknown, path: string, depth: number): OneOfOption[] | null {
  if (!Array.isArray(oneOf) || oneOf.length < 2 || oneOf.length > MAX_ENUM) return null
  if (!oneOf.every(isObjectSchema)) return null
  const members = oneOf as Record<string, unknown>[]
  const consts = members.map(constsOf)
  const tag = Object.keys(consts[0]).find((k) => {
    if (!consts.every((c) => Object.hasOwn(c, k))) return false
    const seen = new Set(consts.map((c) => JSON.stringify(c[k])))
    return seen.size === consts.length
  })
  if (tag === undefined) return null
  return members.map((m, i) => {
    const title = own(m, 'title')
    return {
      title: typeof title === 'string' && title.trim() ? title : String(consts[i][tag]),
      fields: fieldsOf(m, path, depth + 1).filter((f) => !Object.hasOwn(consts[i], f.key)),
      const: consts[i],
    }
  })
}

// constsOf is an object schema's properties that hold a scalar const, in a
// null-prototype object (a property may be called __proto__).
function constsOf(schema: Record<string, unknown>): Record<string, unknown> {
  const props = own(schema, 'properties') as Record<string, unknown>
  const out = Object.create(null) as Record<string, unknown>
  for (const k of Object.keys(props)) {
    const p = props[k]
    if (isRecord(p) && Object.hasOwn(p, 'const') && isScalar(p.const)) out[k] = p.const
  }
  return out
}

// fits reports whether value is one field's kind can edit: a field that
// holds anything else is edited as JSON, so nothing is lost. A number or
// boolean may hold a string that is exactly one parameter placeholder.
export function fits(field: FieldModel, value: unknown): boolean {
  switch (field.kind) {
    case 'string':
      return typeof value === 'string'
    case 'number':
    case 'integer':
      return (typeof value === 'number' && Number.isFinite(value)) || (typeof value === 'string' && isPlaceholder(value))
    case 'boolean':
      return typeof value === 'boolean' || (typeof value === 'string' && isPlaceholder(value))
    case 'enum':
      // A sensitive enum is a password input: it takes any text.
      return (field.sensitive && typeof value === 'string') || (field.enum ?? []).some((c) => Object.is(c, value))
    case 'array':
      return Array.isArray(value)
    case 'map':
      return isRecord(value) && Object.values(value).every((v) => fits(field.values as FieldModel, v))
    case 'object':
    case 'oneOf':
      return isRecord(value)
    default:
      return true
  }
}

// optionOf is the oneOf option whose consts value holds, if any.
export function optionOf(field: FieldModel, value: unknown): OneOfOption | undefined {
  if (!isRecord(value)) return undefined
  return field.options?.find((o) => {
    const c = o.const ?? {}
    return Object.keys(c).every((k) => Object.hasOwn(value, k) && Object.is(value[k], c[k]))
  })
}

// withKey is a copy of obj with key set to v, or without key when v is
// undefined. Keys are defined, never assigned, so a key called __proto__
// stays a plain property.
export function withKey(obj: Record<string, unknown>, key: string, v: unknown): Record<string, unknown> {
  const out = { ...obj }
  if (v === undefined) delete out[key]
  else Object.defineProperty(out, key, { value: v, writable: true, enumerable: true, configurable: true })
  return out
}
