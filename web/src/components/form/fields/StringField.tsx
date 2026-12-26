import { Input } from '../../ui/input'
import { FieldFrame, placeholderOf, useFieldIds, useForm, type FieldProps } from './shared'

// StringField is a text input (a password input for a sensitive field).
// Clearing an optional field removes its key (an array's item, which
// is required, becomes "").
export function StringField({ field, path, value, onChange }: FieldProps) {
  const ids = useFieldIds(field, path)
  const { disabled } = useForm()
  return (
    <FieldFrame field={field} ids={ids}>
      <Input
        id={ids.id}
        type={field.sensitive ? 'password' : 'text'}
        autoComplete={field.sensitive ? 'off' : undefined}
        placeholder={field.sensitive ? undefined : placeholderOf(field)}
        required={field.required}
        disabled={disabled}
        aria-describedby={ids.describedBy}
        aria-invalid={ids.invalid || undefined}
        value={typeof value === 'string' ? value : ''}
        onChange={(e) => {
          const t = e.target.value
          onChange(t === '' && !field.required ? undefined : t)
        }}
      />
    </FieldFrame>
  )
}
