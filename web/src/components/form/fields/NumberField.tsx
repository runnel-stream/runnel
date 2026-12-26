import { useEffect, useRef, useState } from 'react'
import { isPlaceholder } from '../../../lib/placeholder'
import { Input } from '../../ui/input'
import { emptyItem, FieldFrame, placeholderOf, useFieldIds, useForm, type FieldProps } from './shared'

export const notNumber = 'Not a number or a parameter placeholder.'
export const notInteger = 'Not a whole number or a parameter placeholder.'

const display = (v: unknown) => (typeof v === 'number' || typeof v === 'string' ? String(v) : '')

// Decimal notation only: Number() would also read 0x10, 0b1 and 0o7.
const decimal = /^-?\d+(\.\d+)?([eE][+-]?\d+)?$/

// parseNumber reads typed text: undefined for none (an error inside an
// array, whose item clearing never removes), a placeholder as the
// string, else a finite decimal number (whole for an integer), else an
// error.
function parseNumber(text: string, integer: boolean, inArray: boolean): { ok: true; value: unknown } | { ok: false; error: string } {
  const t = text.trim()
  if (t === '') return inArray ? { ok: false, error: emptyItem } : { ok: true, value: undefined }
  if (isPlaceholder(t)) return { ok: true, value: t }
  const n = decimal.test(t) ? Number(t) : NaN
  if (!Number.isFinite(n)) return { ok: false, error: notNumber }
  if (integer && !Number.isInteger(n)) return { ok: false, error: notInteger }
  return { ok: true, value: n }
}

// NumberField is a text input for a number, an integer or one parameter
// placeholder. Text that is none of these stays as typed with a message
// and changes nothing.
export function NumberField({ field, path, value, onChange, inArray = false }: FieldProps) {
  const [text, setText] = useState(() => display(value))
  const [problem, setProblem] = useState<string>()
  // The value this field last sent: when value differs from it, the value
  // was changed from outside (undo, the JSON view) and the text follows.
  const sent = useRef<unknown>(value)
  useEffect(() => {
    if (Object.is(value, sent.current)) return
    sent.current = value
    setText(display(value))
    setProblem(undefined)
  }, [value])
  const ids = useFieldIds(field, path, problem)
  const { disabled } = useForm()
  const integer = field.kind === 'integer'
  return (
    <FieldFrame field={field} ids={ids}>
      <Input
        id={ids.id}
        type={field.sensitive ? 'password' : 'text'}
        autoComplete={field.sensitive ? 'off' : undefined}
        inputMode={integer ? 'numeric' : 'decimal'}
        className="font-mono"
        placeholder={field.sensitive ? undefined : placeholderOf(field)}
        required={field.required}
        disabled={disabled}
        aria-describedby={ids.describedBy}
        aria-invalid={ids.invalid || undefined}
        value={text}
        onChange={(e) => {
          setText(e.target.value)
          const r = parseNumber(e.target.value, integer, inArray)
          if (!r.ok) {
            setProblem(r.error)
            return
          }
          setProblem(undefined)
          sent.current = r.value
          onChange(r.value)
        }}
      />
    </FieldFrame>
  )
}
