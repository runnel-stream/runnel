import { isRecord, optionOf, own } from '../../../lib/schema'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../../ui/select'
import { FieldFrame, useFieldIds, useForm, type FieldProps } from './shared'
import { FieldList } from './ObjectField'

// OneOfField is a select of the options' titles and the chosen option's
// fields. Choosing an option replaces the object with that option's
// consts, dropping every key any option names; keys no option names are
// kept.
export function OneOfField({ field, path, value, onChange }: FieldProps) {
  const ids = useFieldIds(field, path)
  const { disabled } = useForm()
  const options = field.options ?? []
  const current = optionOf(field, value)
  const index = current ? options.indexOf(current) : -1
  const named = new Set(options.flatMap((o) => [...Object.keys(o.const ?? {}), ...o.fields.map((f) => f.key)]))

  const choose = (i: number) => {
    const next: Record<string, unknown> = {}
    const src = isRecord(value) ? value : {}
    const put = (k: string, v: unknown) => Object.defineProperty(next, k, { value: v, writable: true, enumerable: true, configurable: true })
    for (const k of Object.keys(src)) if (!named.has(k)) put(k, own(src, k))
    const c = options[i]?.const ?? {}
    for (const k of Object.keys(c)) put(k, c[k])
    onChange(next)
  }

  return (
    <div className="grid gap-3">
      <FieldFrame field={field} ids={ids}>
        <Select value={index >= 0 ? String(index) : ''} disabled={disabled} onValueChange={(v) => choose(Number(v))}>
          <SelectTrigger id={ids.id} aria-required={field.required || undefined} aria-describedby={ids.describedBy} aria-invalid={ids.invalid || undefined}>
            <SelectValue placeholder="Choose…" />
          </SelectTrigger>
          <SelectContent>
            {options.map((o, i) => (
              <SelectItem key={i} value={String(i)}>
                {o.title}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      </FieldFrame>
      {current && current.fields.length > 0 && (
        <div className="border-l-2 border-border pl-3">
          <FieldList fields={current.fields} path={path} value={value} onChange={onChange} />
        </div>
      )}
    </div>
  )
}
