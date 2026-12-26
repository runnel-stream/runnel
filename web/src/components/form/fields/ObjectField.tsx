import { useEffect, useRef } from 'react'
import { isRecord, own, pointer, withKey, type FieldModel } from '../../../lib/schema'
import { Group, useFieldIds, useForm, type FieldProps } from './shared'

// FieldList draws fields over the properties of one object value. Keys of
// the value that no field knows are kept as they are.
export function FieldList({ fields, path, value, onChange }: { fields: FieldModel[]; path: string; value: unknown; onChange: (v: Record<string, unknown>) => void }) {
  const { Field } = useForm()
  const obj = isRecord(value) ? value : {}
  return (
    <div className="grid gap-4">
      {fields.map((f) => (
        <Field key={f.key} field={f} path={pointer(path, f.key)} value={own(obj, f.key)} onChange={(v) => onChange(withKey(obj, f.key, v))} />
      ))}
    </div>
  )
}

// ObjectField is a nested object: a group of its fields. An absent object
// is drawn empty and comes into being with its first value; an optional
// one made that way goes again when edits leave it empty (no stray {}).
export function ObjectField({ field, path, value, onChange, inArray }: FieldProps) {
  const ids = useFieldIds(field, path)
  // made: this field created the object from nothing; sent: what it
  // last sent (a value from elsewhere ends made).
  const made = useRef(false)
  const sent = useRef<unknown>(value)
  useEffect(() => {
    if (!Object.is(value, sent.current)) made.current = false
  }, [value])
  const change = (v: Record<string, unknown>) => {
    if (value === undefined) made.current = true
    const next = made.current && !field.required && Object.keys(v).length === 0 ? undefined : v
    if (next === undefined) made.current = false
    sent.current = next
    onChange(next)
  }
  return (
    <Group field={field} ids={ids} inArray={inArray}>
      <FieldList fields={field.fields ?? []} path={path} value={value} onChange={change} />
    </Group>
  )
}
