import { useCallback, useMemo, useState, type ReactNode } from 'react'
import { containsSensitive, fits, isRecord, modelOf, optionOf, own, pointer, type ConfigError, type FieldModel } from '../../lib/schema'
import { ArrayField } from './fields/ArrayField'
import { BooleanField } from './fields/BooleanField'
import { CodeField } from './fields/CodeField'
import { EnumField } from './fields/EnumField'
import { JsonField } from './fields/JsonField'
import { MapField } from './fields/MapField'
import { NumberField } from './fields/NumberField'
import { FieldList, ObjectField } from './fields/ObjectField'
import { OneOfField } from './fields/OneOfField'
import { FormContext, type FieldProps, type FormContextValue } from './fields/shared'
import { StringField } from './fields/StringField'

export type { ConfigError }

// Field draws one field by its kind. A value the kind cannot edit (a
// string where an object belongs, a value outside an enum) is edited as
// JSON instead, so nothing the config holds is lost.
function Field(props: FieldProps): ReactNode {
  const { field, value } = props
  if (value !== undefined && !fits(field, value)) return <JsonField {...props} field={{ ...field, kind: 'json' }} />
  switch (field.kind) {
    case 'string':
      return field.lang ? <CodeField {...props} /> : <StringField {...props} />
    case 'number':
    case 'integer':
      return <NumberField {...props} />
    case 'boolean':
      return <BooleanField {...props} />
    case 'enum':
      return <EnumField {...props} />
    case 'array':
      return <ArrayField {...props} />
    case 'object':
      return <ObjectField {...props} />
    case 'map':
      return <MapField {...props} />
    case 'oneOf':
      return <OneOfField {...props} />
    default:
      return <JsonField {...props} />
  }
}

// placed gathers the pointers the form draws a field or group at, as
// Field and the group fields draw them, so that the errors anywhere else
// can be listed above the form.
function placed(fields: FieldModel[], value: unknown, base: string, out: Set<string>) {
  const obj = isRecord(value) ? value : {}
  for (const f of fields) placeField(f, own(obj, f.key), pointer(base, f.key), out)
}

function placeField(f: FieldModel, v: unknown, path: string, out: Set<string>) {
  out.add(path)
  if (v !== undefined && !fits(f, v)) return
  if (f.kind === 'object') placed(f.fields ?? [], v, path, out)
  else if (f.kind === 'oneOf') placed(optionOf(f, v)?.fields ?? [], v, path, out)
  else if (f.kind === 'array' && f.items && Array.isArray(v)) v.forEach((x, i) => placeField(f.items!, x, pointer(path, i), out))
  else if (f.kind === 'map' && isRecord(v)) for (const k of Object.keys(v)) out.add(pointer(path, k))
}

const noErrors: ConfigError[] = []

const whole: Omit<FieldModel, 'holdsSensitive'> = { key: '', path: '', kind: 'json', title: 'Config (JSON)', required: false, sensitive: false }

const mustBeObject = (v: unknown) => (isRecord(v) ? undefined : 'The config must be a JSON object.')

export interface SchemaFormProps {
  // The rill's configSchema: any JSON value.
  schema: unknown
  value: Record<string, unknown>
  onChange: (value: Record<string, unknown>) => void
  // The server's errors: each shown under the field at its path, at the
  // top of the group at its path, or else above the form.
  errors?: ConfigError[]
  disabled?: boolean
}

// SchemaForm edits a config through a form drawn from its schema: a
// field per property it can draw, a JSON editor for each one it cannot,
// and one JSON editor for the whole config when the schema has no
// properties. It never drops keys it does not know, and checks nothing
// itself but the text typed into number, parameter and JSON fields.
export function SchemaForm({ schema, value, onChange, errors = noErrors, disabled = false }: SchemaFormProps) {
  const model = useMemo(() => modelOf(schema), [schema])
  const wholeField = useMemo<FieldModel>(() => ({ ...whole, holdsSensitive: containsSensitive(schema) }), [schema])
  const byPath = useMemo(() => {
    const m = new Map<string, string[]>()
    for (const e of errors) m.set(e.path, [...(m.get(e.path) ?? []), e.message])
    return m
  }, [errors])
  // What fields hold back from the value, by field id: listed with the
  // problems above the form until the field withdraws them.
  const [held, setHeld] = useState<ReadonlyMap<string, ConfigError[]>>(new Map())
  const report = useCallback((id: string, problems: ConfigError[]) => {
    setHeld((m) => {
      if (problems.length === 0 && !m.has(id)) return m
      const next = new Map(m)
      if (problems.length === 0) next.delete(id)
      else next.set(id, problems)
      return next
    })
  }, [])
  const ctx = useMemo<FormContextValue>(() => ({ errorsAt: (p) => byPath.get(p) ?? [], disabled, Field, report }), [byPath, disabled, report])

  const known = new Set<string>()
  if (model) placed(model, value, '', known)
  else known.add('')
  const elsewhere = [...errors.filter((e) => !known.has(e.path)), ...[...held.values()].flat()]

  return (
    <FormContext.Provider value={ctx}>
      <div className="grid gap-4">
        {elsewhere.length > 0 && (
          <ul aria-label="Config problems" className="grid gap-1 rounded-md border border-destructive/40 bg-destructive/5 p-2">
            {elsewhere.map((e, i) => (
              <li key={i} className="whitespace-pre-wrap break-words text-[11px] text-destructive">
                {e.path && <span className="mr-1 font-mono">{e.path}</span>}
                {e.message}
              </li>
            ))}
          </ul>
        )}
        {model ? (
          <FieldList fields={model} path="" value={value} onChange={onChange} />
        ) : (
          <JsonField field={wholeField} path="" value={value} check={mustBeObject} empty={{}} minHeight="10rem" onChange={(v) => onChange(v as Record<string, unknown>)} />
        )}
      </div>
    </FormContext.Provider>
  )
}
