import { CodeEditor } from '../../common/CodeEditor'
import { FieldFrame, placeholderOf, useFieldIds, useForm, type FieldProps } from './shared'

// CodeField is a multiline string: a code editor for x-lang sql,
// javascript or json, a plain multiline text box for text (and format
// textarea). Both start about 6 lines tall and grow to about 20, then
// scroll. Like StringField, clearing an optional field removes its key.
export function CodeField({ field, path, value, onChange }: FieldProps) {
  const ids = useFieldIds(field, path)
  const { disabled } = useForm()
  const text = typeof value === 'string' ? value : ''
  const change = (t: string) => onChange(t === '' && !field.required ? undefined : t)
  if (field.lang && field.lang !== 'text') {
    return (
      <FieldFrame field={field} ids={ids} labelFor={false}>
        <CodeEditor
          lang={field.lang}
          label={field.title}
          describedBy={ids.describedBy}
          invalid={ids.invalid}
          required={field.required}
          readOnly={disabled}
          placeholder={placeholderOf(field)}
          value={text}
          onChange={change}
        />
      </FieldFrame>
    )
  }
  return (
    <FieldFrame field={field} ids={ids}>
      <textarea
        id={ids.id}
        rows={6}
        required={field.required}
        disabled={disabled}
        placeholder={placeholderOf(field)}
        aria-describedby={ids.describedBy}
        aria-invalid={ids.invalid || undefined}
        value={text}
        onChange={(e) => change(e.target.value)}
        className="max-h-[22rem] min-h-[7rem] w-full resize-y rounded-md border border-input bg-card px-3 py-2 text-sm shadow-sm [field-sizing:content] placeholder:text-muted-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring/40 disabled:cursor-not-allowed disabled:opacity-50"
      />
    </FieldFrame>
  )
}
