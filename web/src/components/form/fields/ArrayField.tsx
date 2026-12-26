import { useEffect, useRef, useState } from 'react'
import { ArrowDown, ArrowUp, Plus, X } from 'lucide-react'
import { fits, own, pointer, withKey, type FieldModel } from '../../../lib/schema'
import { Button } from '../../ui/button'
import { Group, useFieldIds, useForm, type FieldProps } from './shared'

// blank is the value a new item (or map value) starts with: its schema's
// default when that fits, an object filled from the defaults (that fit)
// of the properties that have one, else an empty value of its kind.
export function blank(item: FieldModel): unknown {
  if (item.default !== undefined && fits(item, item.default)) return structuredClone(item.default)
  switch (item.kind) {
    case 'string':
      return ''
    case 'number':
    case 'integer':
      return 0
    case 'boolean':
      return false
    case 'enum':
      return item.enum?.[0] ?? null
    case 'object': {
      let out: Record<string, unknown> = {}
      for (const f of item.fields ?? []) if (f.default !== undefined && fits(f, f.default)) out = withKey(out, f.key, structuredClone(f.default))
      return out
    }
    case 'map':
      return {}
    case 'oneOf':
      return { ...(item.options?.[0]?.const ?? {}) }
    default:
      return null
  }
}

// summary is one line of an item header, at most 60 characters.
const summary = (s: string) => {
  const line = s.replace(/\s+/g, ' ').trim()
  return line.length > 60 ? `${line.slice(0, 59)}…` : line
}

const move = (list: unknown[], from: number, to: number) => {
  const out = list.slice()
  const [v] = out.splice(from, 1)
  out.splice(to, 0, v)
  return out
}

// ArrayField is a list of items, each drawn by the items' field, with
// add, remove and move up and down. Clearing an item's text never
// removes it (its field says so and keeps the value): an array has no
// holes.
export function ArrayField({ field, path, value, onChange, inArray }: FieldProps) {
  const ids = useFieldIds(field, path)
  const { Field, disabled } = useForm()
  // Rows are keyed by index, so their Move and Remove buttons stay mounted
  // (and focused) through a move. The item's field inside is keyed also by
  // a generation bumped on every move and remove, so those remount every
  // item's field: a JSON editor revealed for one item never shows another
  // item's value without its own click. Typing changes no key, so an item
  // being edited stays mounted.
  const [generation, setGeneration] = useState(0)
  // After a move, focus follows the item that moved (its button in the
  // same direction, else the other one when it reached an end); after a
  // remove it goes to Add, so that a second key press never acts on
  // another item.
  const buttons = useRef(new Map<string, HTMLButtonElement>())
  const addButton = useRef<HTMLButtonElement>(null)
  const focusNext = useRef<{ index: number; dir: 'up' | 'down' } | 'add' | null>(null)
  useEffect(() => {
    const f = focusNext.current
    if (!f) return
    focusNext.current = null
    if (f === 'add') return addButton.current?.focus()
    const other = f.dir === 'up' ? 'down' : 'up'
    const first = buttons.current.get(`${f.index}-${f.dir}`)
    const target = first && !first.disabled ? first : buttons.current.get(`${f.index}-${other}`)
    target?.focus()
  })
  const reorder = (next: unknown[], focus: { index: number; dir: 'up' | 'down' } | 'add') => {
    focusNext.current = focus
    setGeneration((g) => g + 1)
    onChange(next)
  }
  const buttonRef = (key: string) => (el: HTMLButtonElement | null) => {
    if (el) buttons.current.set(key, el)
    else buttons.current.delete(key)
  }
  const list = Array.isArray(value) ? value : []
  const item = field.items as FieldModel
  // An item's header: its x-key property when that holds text or a
  // number, else its number.
  const name = (i: number) => {
    const k = field.itemKey ? own(list[i], field.itemKey) : undefined
    if ((typeof k === 'string' && k.trim()) || typeof k === 'number') return summary(String(k))
    return item.title ? `${item.title} ${i + 1}` : `Item ${i + 1}`
  }
  return (
    <Group
      field={field}
      ids={ids}
      inArray={inArray}
      actions={
        <div>
          <Button ref={addButton} variant="outline" size="sm" disabled={disabled} onClick={() => onChange([...list, blank(item)])}>
            <Plus aria-hidden />
            Add
          </Button>
        </div>
      }
    >
      {list.length === 0 && <p className="text-[11px] text-muted-foreground">No items.</p>}
      {list.map((v, i) => (
        <div key={i} className="flex items-start gap-2">
          <div key={generation} className="min-w-0 flex-1">
            <Field
              field={{ ...item, key: String(i), title: name(i) }}
              path={pointer(path, i)}
              value={v}
              inArray
              onChange={(nv) => {
                if (nv !== undefined) onChange(list.map((x, j) => (j === i ? nv : x)))
              }}
            />
          </div>
          <div className="flex shrink-0 gap-0.5 pt-5">
            <Button variant="ghost" size="icon" className="h-7 w-7" ref={buttonRef(`${i}-up`)} aria-label={`Move item ${i + 1} up`} disabled={disabled || i === 0} onClick={() => reorder(move(list, i, i - 1), { index: i - 1, dir: 'up' })}>
              <ArrowUp aria-hidden />
            </Button>
            <Button variant="ghost" size="icon" className="h-7 w-7" ref={buttonRef(`${i}-down`)} aria-label={`Move item ${i + 1} down`} disabled={disabled || i === list.length - 1} onClick={() => reorder(move(list, i, i + 1), { index: i + 1, dir: 'down' })}>
              <ArrowDown aria-hidden />
            </Button>
            <Button variant="ghost" size="icon" className="h-7 w-7" aria-label={`Remove item ${i + 1}`} disabled={disabled} onClick={() => reorder(list.filter((_, j) => j !== i), 'add')}>
              <X aria-hidden />
            </Button>
          </div>
        </div>
      ))}
    </Group>
  )
}
