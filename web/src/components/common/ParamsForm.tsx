import { useId, type ReactNode } from 'react'
import { parseTyped } from '../../lib/json'
import { Input } from '../ui/input'
import { Label } from '../ui/label'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select'
import { Switch } from '../ui/switch'
import { JsonEditor } from './JsonEditor'

// A run's params as being typed: per property its text (or a switch's
// state, or an enum's index); in whole mode one JSON text under
// wholeValue. paramsOf turns it into params.
export type ParamsDraft = Record<string, string | boolean>

// Problems per property (wholeValue in whole mode), shown under each.
export type ParamsErrors = Record<string, string>

// The key of the draft and errors when one editor holds all the params.
export const wholeValue = ''

type Kind = 'string' | 'number' | 'integer' | 'boolean' | 'enum' | 'json'

interface Field {
  name: string
  kind: Kind
  title: string
  description: string
  required: boolean
  sensitive: boolean
  choices: unknown[]
  default: unknown
}

type Primitive = string | number | boolean

const isRecord = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v)

const isPrimitive = (v: unknown): v is Primitive => typeof v === 'string' || typeof v === 'number' || typeof v === 'boolean'

// fieldsOf is a field per top-level property of schema, or null when
// schema is not an object schema with properties (then one JSON editor
// holds the params).
function fieldsOf(schema: unknown): Field[] | null {
  if (!isRecord(schema) || !isRecord(schema.properties)) return null
  if (schema.type !== undefined && schema.type !== 'object') return null
  const entries = Object.entries(schema.properties)
  if (entries.length === 0) return null
  const required = new Set(Array.isArray(schema.required) ? schema.required.filter((r) => typeof r === 'string') : [])
  return entries.map(([name, p]) => {
    const prop = isRecord(p) ? p : {}
    return {
      name,
      kind: kindOf(prop, prop['x-sensitive'] === true),
      title: typeof prop.title === 'string' && prop.title ? prop.title : name,
      description: typeof prop.description === 'string' ? prop.description : '',
      required: required.has(name),
      sensitive: prop['x-sensitive'] === true,
      choices: Array.isArray(prop.enum) ? prop.enum : [],
      default: prop.default,
    }
  })
}

// kindOf is the field kind of a property. A sensitive property without a
// type is a string: its text is never parsed as JSON.
function kindOf(prop: Record<string, unknown>, sensitive: boolean): Kind {
  if (Array.isArray(prop.enum) && prop.enum.length > 0 && prop.enum.every(isPrimitive)) return 'enum'
  if (sensitive && prop.type === undefined) return 'string'
  switch (prop.type) {
    case 'string':
    case 'number':
    case 'integer':
    case 'boolean':
      return prop.type
    default:
      return 'json'
  }
}

// sensitiveIn reports whether property name of schema is marked
// x-sensitive (a field the form never prefills).
export function sensitiveIn(schema: unknown, name: string): boolean {
  return fieldsOf(schema)?.some((f) => f.name === name && f.sensitive) ?? false
}

// The value the API puts in place of a sensitive param's (params.Masked
// in internal/params/sensitive.go).
export const maskedValue = '***'

// holdsMasked reports whether v is maskedValue or holds it at any depth
// (a run's record masks a sensitive leaf inside an object or an array):
// such a param must be typed again, never sent with the mask in it.
export function holdsMasked(v: unknown): boolean {
  if (v === maskedValue) return true
  if (Array.isArray(v)) return v.some(holdsMasked)
  return isRecord(v) && Object.values(v).some(holdsMasked)
}

// draftOf is the draft a form starts from: each property's value in
// initial when given (a run's params, for running it again), else its
// default; but never a sensitive property's, and never a value that holds
// maskedValue anywhere (a param masked in a run's record): those start
// empty.
export function draftOf(schema: unknown, initial?: Record<string, unknown>): ParamsDraft {
  const fields = fieldsOf(schema)
  if (!fields) {
    if (!initial) return { [wholeValue]: '{}' }
    const kept = Object.fromEntries(Object.entries(initial).filter(([, v]) => !holdsMasked(v)))
    return { [wholeValue]: JSON.stringify(kept, null, 2) }
  }
  const draft: ParamsDraft = {}
  for (const f of fields) {
    const given = initial && f.name in initial ? initial[f.name] : f.default
    const d = f.sensitive || holdsMasked(given) ? undefined : given
    switch (f.kind) {
      case 'boolean':
        draft[f.name] = d === true
        break
      case 'enum': {
        const i = f.choices.indexOf(d)
        draft[f.name] = i < 0 ? '' : String(i)
        break
      }
      case 'json':
        draft[f.name] = d === undefined ? '' : JSON.stringify(d, null, 2)
        break
      default:
        draft[f.name] = isPrimitive(d) ? String(d) : ''
    }
  }
  return draft
}

// rebaseDraft carries what was typed under schema prev over to schema
// next: a value is kept for a property that still exists with the same
// kind and sensitivity (an enum also with the same choices, its value
// being an index);
// everything else starts from next's defaults.
export function rebaseDraft(prev: unknown, next: unknown, draft: ParamsDraft): ParamsDraft {
  const out = draftOf(next)
  const before = fieldsOf(prev)
  const after = fieldsOf(next)
  if (!before || !after) {
    if (!before && !after && wholeValue in draft) out[wholeValue] = draft[wholeValue]
    return out
  }
  const old = new Map(before.map((f) => [f.name, f]))
  for (const f of after) {
    const o = old.get(f.name)
    // A change of sensitivity drops the value: text typed into a password
    // field must not show in a plain one.
    if (!o || o.kind !== f.kind || o.sensitive !== f.sensitive || !(f.name in draft)) continue
    if (f.kind === 'enum' && JSON.stringify(o.choices) !== JSON.stringify(f.choices)) continue
    out[f.name] = draft[f.name]
  }
  return out
}

// paramsOf checks a draft against schema: required values present,
// numbers that parse, JSON that parses. With no errors, params is what to
// send (undefined for none).
export function paramsOf(schema: unknown, draft: ParamsDraft): { params?: Record<string, unknown>; errors: ParamsErrors } {
  const fields = fieldsOf(schema)
  if (!fields) {
    const text = String(draft[wholeValue] ?? '').trim()
    if (!text) return { errors: {} }
    const v = parseTyped(text)
    if (!v.ok) return { errors: { [wholeValue]: v.error } }
    if (!isRecord(v.value)) return { errors: { [wholeValue]: 'Params must be a JSON object.' } }
    return { params: v.value, errors: {} }
  }
  const params: Record<string, unknown> = {}
  const errors: ParamsErrors = {}
  for (const f of fields) {
    const raw = draft[f.name]
    if (f.kind === 'boolean') {
      params[f.name] = raw === true
      continue
    }
    const text = typeof raw === 'string' ? raw : ''
    if ((f.kind === 'string' ? text : text.trim()) === '') {
      if (f.required) errors[f.name] = 'Required.'
      continue
    }
    switch (f.kind) {
      case 'string':
        params[f.name] = text
        break
      case 'enum':
        params[f.name] = f.choices[Number(text)]
        break
      case 'number':
      case 'integer': {
        const n = Number(text.trim())
        if (!Number.isFinite(n)) errors[f.name] = 'Must be a number.'
        else if (f.kind === 'integer' && !Number.isInteger(n)) errors[f.name] = 'Must be a whole number.'
        else params[f.name] = n
        break
      }
      case 'json': {
        const v = parseTyped(text)
        if (v.ok) params[f.name] = v.value
        else errors[f.name] = v.error
      }
    }
  }
  return Object.keys(errors).length > 0 ? { errors } : { params, errors }
}

interface ParamsFormProps {
  // The Pipeline's spec.params: a JSON Schema, or anything else.
  schema: unknown
  value: ParamsDraft
  onChange: (value: ParamsDraft) => void
  errors?: ParamsErrors
}

// ParamsForm is a field per top-level property of a params schema
// (text, number, switch, choice, password for x-sensitive, JSON for any
// other shape), or one JSON editor when the schema has no properties.
export function ParamsForm({ schema, value, onChange, errors = {} }: ParamsFormProps) {
  const fields = fieldsOf(schema)
  const base = useId()
  const set = (name: string, v: string | boolean) => onChange({ ...value, [name]: v })

  if (!fields) {
    const errorId = `${base}-whole-error`
    const error = errors[wholeValue]
    return (
      <div className="grid gap-1.5">
        <JsonEditor
          label="Params (JSON)"
          value={String(value[wholeValue] ?? '')}
          onChange={(v) => set(wholeValue, v)}
          minHeight="8rem"
          invalid={!!error}
          describedBy={error ? errorId : undefined}
        />
        {error ? <Problem id={errorId}>{error}</Problem> : <p className="text-[11px] text-muted-foreground">The pipeline declares no params schema; any JSON object is sent as it is.</p>}
      </div>
    )
  }

  return (
    <div className="grid gap-4">
      {fields.map((f, i) => (
        <FieldRow key={f.name} id={`${base}-${i}`} field={f} value={value[f.name]} error={errors[f.name]} onChange={(v) => set(f.name, v)} />
      ))}
    </div>
  )
}

// The choice of no value in an optional enum: not an index, so no choice
// is called that.
const noChoice = '-'

function FieldRow({ id, field: f, value, error, onChange }: { id: string; field: Field; value: string | boolean | undefined; error?: string; onChange: (v: string | boolean) => void }) {
  const descId = `${id}-desc`
  const errorId = `${id}-error`
  const describedBy = [f.description && descId, error && errorId].filter(Boolean).join(' ') || undefined
  const text = typeof value === 'string' ? value : ''
  const common = { id, 'aria-describedby': describedBy, 'aria-invalid': error ? true : undefined }

  let control: ReactNode
  if (f.kind === 'boolean') {
    control = <Switch {...common} checked={value === true} onCheckedChange={onChange} />
  } else if (f.kind === 'enum') {
    control = (
      <Select value={text === '' ? (f.required ? '' : noChoice) : text} onValueChange={(v) => onChange(v === noChoice ? '' : v)}>
        <SelectTrigger {...common}>
          <SelectValue placeholder="Choose…" />
        </SelectTrigger>
        <SelectContent>
          {!f.required && <SelectItem value={noChoice}>None</SelectItem>}
          {f.choices.map((c, i) => (
            <SelectItem key={i} value={String(i)}>
              {String(c)}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
    )
  } else if (f.sensitive) {
    control = <Input {...common} type="password" autoComplete="new-password" value={text} onChange={(e) => onChange(e.target.value)} />
  } else if (f.kind === 'json') {
    control = <JsonEditor label={f.title} describedBy={describedBy} invalid={!!error} value={text} onChange={onChange} minHeight="4.5rem" />
  } else {
    const numeric = f.kind === 'number' || f.kind === 'integer'
    control = (
      <Input
        {...common}
        type="text"
        inputMode={numeric ? (f.kind === 'integer' ? 'numeric' : 'decimal') : undefined}
        className={numeric ? 'font-mono' : undefined}
        value={text}
        onChange={(e) => onChange(e.target.value)}
      />
    )
  }

  const label = (
    <Label htmlFor={f.kind === 'json' && !f.sensitive ? undefined : id} className="text-xs">
      {f.title}
      {f.required && (
        <span aria-hidden className="ml-0.5 text-destructive">
          *
        </span>
      )}
    </Label>
  )

  return (
    <div className="grid gap-1.5">
      {f.kind === 'boolean' ? (
        <div className="flex items-center justify-between gap-3">
          {label}
          {control}
        </div>
      ) : (
        <>
          {label}
          {control}
        </>
      )}
      {f.description && (
        <p id={descId} className="text-[11px] text-muted-foreground">
          {f.description}
        </p>
      )}
      {error && <Problem id={errorId}>{error}</Problem>}
    </div>
  )
}

function Problem({ id, children }: { id: string; children: ReactNode }) {
  return (
    <p id={id} className="whitespace-pre-wrap break-words text-[11px] text-destructive">
      {children}
    </p>
  )
}
