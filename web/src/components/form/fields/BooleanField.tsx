import { useEffect, useRef, useState } from 'react'
import { isPlaceholder } from '../../../lib/placeholder'
import { Button } from '../../ui/button'
import { Input } from '../../ui/input'
import { Switch } from '../../ui/switch'
import { emptyItem, FieldFrame, useFieldIds, useForm, type FieldProps } from './shared'

export const notPlaceholder = 'Not a parameter placeholder.'

// BooleanField is a switch, or, after "Use a parameter", a text input
// that takes exactly one parameter placeholder.
export function BooleanField({ field, path, value, onChange, inArray = false }: FieldProps) {
  const [param, setParam] = useState(typeof value === 'string')
  const [text, setText] = useState(typeof value === 'string' ? value : '')
  const [problem, setProblem] = useState<string>()
  const sent = useRef<unknown>(value)
  useEffect(() => {
    if (Object.is(value, sent.current)) return
    sent.current = value
    if (typeof value === 'string') {
      setParam(true)
      setText(value)
    } else if (value !== undefined) {
      setParam(false)
    }
    setProblem(undefined)
  }, [value])
  const ids = useFieldIds(field, path, param ? problem : undefined)
  const { disabled } = useForm()
  const send = (v: unknown) => {
    sent.current = v
    onChange(v)
  }

  const toggle = (
    <Button
      variant="ghost"
      size="sm"
      className="h-6 px-2 text-[11px]"
      aria-pressed={param}
      disabled={disabled}
      onClick={() => {
        if (param) {
          setParam(false)
          setProblem(undefined)
          if (typeof value === 'string') send(field.required ? false : undefined)
        } else {
          setParam(true)
        }
      }}
    >
      {param ? 'Use a switch' : 'Use a parameter'}
    </Button>
  )

  if (param) {
    return (
      <FieldFrame field={field} ids={ids} aside={toggle}>
        <Input
          id={ids.id}
          className="font-mono"
          placeholder="{{$.name}}"
          required={field.required}
          disabled={disabled}
          aria-describedby={ids.describedBy}
          aria-invalid={ids.invalid || undefined}
          value={text}
          onChange={(e) => {
            const t = e.target.value
            setText(t)
            if (t.trim() === '' && inArray) {
              setProblem(emptyItem)
              return
            }
            if (t.trim() === '') {
              setProblem(undefined)
              if (typeof value === 'string') send(undefined)
              return
            }
            if (!isPlaceholder(t.trim())) {
              setProblem(notPlaceholder)
              return
            }
            setProblem(undefined)
            send(t.trim())
          }}
        />
      </FieldFrame>
    )
  }

  const checked = value === true || (value === undefined && field.default === true)
  return (
    <FieldFrame field={field} ids={ids} inline aside={toggle}>
      <Switch
        id={ids.id}
        disabled={disabled}
        aria-required={field.required || undefined}
        aria-describedby={ids.describedBy}
        aria-invalid={ids.invalid || undefined}
        checked={checked}
        onCheckedChange={(c) => send(c)}
      />
    </FieldFrame>
  )
}
