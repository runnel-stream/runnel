import { enumTitle } from '../../../lib/schema'
import { Input } from '../../ui/input'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../../ui/select'
import { FieldFrame, useFieldIds, useForm, type FieldProps } from './shared'

// The choice of no value in an optional enum: not an index.
const none = '-'

// EnumField is a select of the schema's choices (by index, so any scalar
// works), each labelled by its x-enumTitles title or else the raw value
// (the value stored is always the raw choice); an optional one also
// offers None, which removes the key. A
// sensitive enum is a password input instead, so that its choices are not
// on the page: text equal to a choice is that choice, other text is sent
// as typed and the server checks it.
export function EnumField(props: FieldProps) {
  return props.field.sensitive ? <SecretEnum {...props} /> : <EnumSelect {...props} />
}

function SecretEnum({ field, path, value, onChange, inArray }: FieldProps) {
  const ids = useFieldIds(field, path)
  const { disabled } = useForm()
  const choices = field.enum ?? []
  return (
    <FieldFrame field={field} ids={ids}>
      <Input
        id={ids.id}
        type="password"
        autoComplete="off"
        required={field.required}
        disabled={disabled}
        aria-describedby={ids.describedBy}
        aria-invalid={ids.invalid || undefined}
        value={value === undefined || value === null ? '' : String(value)}
        onChange={(e) => {
          const t = e.target.value
          if (t === '') return onChange(field.required || inArray ? '' : undefined)
          const c = choices.find((x) => String(x) === t)
          onChange(c === undefined ? t : c)
        }}
      />
    </FieldFrame>
  )
}

function EnumSelect({ field, path, value, onChange }: FieldProps) {
  const ids = useFieldIds(field, path)
  const { disabled } = useForm()
  const choices = field.enum ?? []
  const i = choices.findIndex((c) => Object.is(c, value))
  const selected = i >= 0 ? String(i) : field.required ? '' : none
  return (
    <FieldFrame field={field} ids={ids}>
      <Select value={selected} disabled={disabled} onValueChange={(v) => onChange(v === none ? undefined : choices[Number(v)])}>
        <SelectTrigger id={ids.id} aria-required={field.required || undefined} aria-describedby={ids.describedBy} aria-invalid={ids.invalid || undefined}>
          <SelectValue placeholder="Choose…" />
        </SelectTrigger>
        <SelectContent>
          {!field.required && <SelectItem value={none}>None</SelectItem>}
          {choices.map((_, j) => (
            <SelectItem key={j} value={String(j)}>
              {enumTitle(field, j)}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
    </FieldFrame>
  )
}
