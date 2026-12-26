import { useEffect, useRef, useState } from 'react'
import { parseTyped } from '../../../lib/json'
import { JsonEditor } from '../../common/JsonEditor'
import { Button } from '../../ui/button'
import { Input } from '../../ui/input'
import { emptyItem, FieldFrame, useFieldIds, useForm, type FieldProps } from './shared'

// textOf is v as JSON text; null when it cannot be written (nested past
// what JSON.stringify can follow).
function textOf(v: unknown): string | null {
  if (v === undefined) return ''
  try {
    return JSON.stringify(v, null, 2) ?? ''
  } catch {
    return null
  }
}

const tooDeep = 'This value is too deeply nested to show.'

type JsonFieldProps = FieldProps & { check?: (v: unknown) => string | undefined; empty?: unknown; minHeight?: string }

export const holdsSensitiveNote = 'Contains fields marked sensitive.'

// JsonField edits one value as JSON text: in the JSON editor, or in a
// password input for a field itself marked sensitive. A value whose
// schema holds a sensitive field below it is not put on the page until
// the person asks ("Show and edit as JSON"), each time the field mounts.
export function JsonField(props: JsonFieldProps) {
  const { field, path } = props
  const [shown, setShown] = useState(false)
  const ids = useFieldIds(field, path)
  const { disabled } = useForm()
  if (field.sensitive || !field.holdsSensitive || shown) return <JsonText {...props} />
  return (
    <FieldFrame field={field} ids={ids} labelFor={false}>
      <div className="flex items-center justify-between gap-2 rounded-md border border-dashed border-border px-3 py-2">
        <p className="text-[11px] text-muted-foreground">{holdsSensitiveNote}</p>
        <Button variant="outline" size="sm" disabled={disabled} onClick={() => setShown(true)}>
          Show and edit as JSON
        </Button>
      </div>
    </FieldFrame>
  )
}

// JsonText is the JSON text of one value. Text that does not parse shows
// "Not valid JSON." and changes nothing; empty text removes the value
// (or sets empty, when given; inside an array it is a problem and
// changes nothing). check refuses a parsed value with a message (the
// whole config must be an object).
function JsonText({
  field,
  path,
  value,
  onChange,
  inArray,
  check,
  empty,
  minHeight = '4.5rem',
}: JsonFieldProps) {
  // null: the value cannot be shown as text, and is kept as it is.
  const [text, setText] = useState<string | null>(() => textOf(value))
  const [problem, setProblem] = useState<string>()
  const sent = useRef<unknown>(value)
  useEffect(() => {
    if (Object.is(value, sent.current)) return
    sent.current = value
    setText(textOf(value))
    setProblem(undefined)
  }, [value])
  const ids = useFieldIds(field, path, problem)
  const { disabled } = useForm()

  const edit = (t: string) => {
    setText(t)
    let v: unknown = empty
    if (t.trim() === '' && inArray) {
      setProblem(emptyItem)
      return
    }
    if (t.trim() !== '') {
      const r = parseTyped(t)
      if (!r.ok) {
        setProblem(r.error)
        return
      }
      v = r.value
    }
    const refused = check?.(v)
    if (refused) {
      setProblem(refused)
      return
    }
    setProblem(undefined)
    sent.current = v
    onChange(v)
  }

  if (text === null) {
    return (
      <FieldFrame field={field} ids={ids} labelFor={false}>
        <p className="rounded-md border border-dashed border-border px-3 py-2 text-[11px] text-muted-foreground">{tooDeep}</p>
      </FieldFrame>
    )
  }
  if (field.sensitive) {
    return (
      <FieldFrame field={field} ids={ids}>
        <Input
          id={ids.id}
          type="password"
          autoComplete="off"
          className="font-mono"
          required={field.required}
          disabled={disabled}
          aria-describedby={ids.describedBy}
          aria-invalid={ids.invalid || undefined}
          value={text}
          onChange={(e) => edit(e.target.value)}
        />
      </FieldFrame>
    )
  }
  return (
    <FieldFrame field={field} ids={ids} labelFor={false}>
      <JsonEditor label={field.title} describedBy={ids.describedBy} invalid={ids.invalid} readOnly={disabled} value={text} onChange={edit} minHeight={minHeight} />
    </FieldFrame>
  )
}
