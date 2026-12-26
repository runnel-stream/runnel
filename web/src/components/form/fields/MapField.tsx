import { useEffect, useRef, useState } from 'react'
import { Plus, X } from 'lucide-react'
import { isRecord, own, pointer, withKey, type FieldModel } from '../../../lib/schema'
import { Button } from '../../ui/button'
import { Input } from '../../ui/input'
import { Label } from '../../ui/label'
import { blank } from './ArrayField'
import { Group, Problems, useFieldIds, useForm, type FieldProps } from './shared'

export const emptyKey = 'Enter a key.'
export const duplicateKey = 'Another row has this key.'

interface Row {
  id: number
  key: string
  value: unknown
  // loaded: the row came from the value and its key has not been edited
  // (an empty key the config holds is kept as it is).
  loaded: boolean
  // held: the row is not written: its key is empty (a row the person
  // made or edited) or another written row has it.
  held: boolean
}

let nextId = 0
const rowsOf = (v: unknown): Row[] => (isRecord(v) ? Object.keys(v).map((k) => ({ id: nextId++, key: k, value: own(v, k), loaded: true, held: false })) : [])

// settle decides which rows are written after an edit. A written row that
// was not edited keeps its key: an edit never displaces it. Then the held
// rows, in order, take keys still free, and last the row whose key was
// just edited, which is held when its key is empty or taken.
function settle(rows: Row[], edited?: number): Row[] {
  const taken = new Set<string>()
  const free = (r: Row) => (r.key !== '' || r.loaded) && !taken.has(r.key)
  const out = rows.map((r) => ({ ...r }))
  const claim = (r: Row) => {
    r.held = !free(r)
    if (!r.held) taken.add(r.key)
  }
  for (const r of out) if (!r.held && r.id !== edited) claim(r)
  for (const r of out) if (r.held && r.id !== edited) claim(r)
  for (const r of out) if (r.id === edited) claim(r)
  return out
}

const problemOf = (r: Row) => (!r.held ? undefined : r.key === '' ? emptyKey : duplicateKey)

// MapField edits an object of free keys whose values share one scalar or
// enum schema: a row per key, a key input and the value's field, in the
// order entered. A row whose key is empty, or is the key of another
// written row, is held back: shown with a problem at the row and in the
// form's problems, and not written, so it never replaces another key's
// value.
export function MapField({ field, path, value, onChange, inArray }: FieldProps) {
  const ids = useFieldIds(field, path)
  const { Field, disabled, report } = useForm()
  const values = field.values as FieldModel
  const [rows, setRows] = useState<Row[]>(() => rowsOf(value))
  // sent: what this field last sent; a value from elsewhere (undo, the
  // JSON view) rebuilds the rows. made: this field made the object from
  // nothing, so an optional one goes again when its last row does.
  const sent = useRef<unknown>(value)
  const made = useRef(false)
  useEffect(() => {
    if (Object.is(value, sent.current)) return
    sent.current = value
    made.current = false
    setRows(rowsOf(value))
  }, [value])
  // The rows held back, in the form's problems while there are any.
  const heldText = rows.flatMap((r, i) => (r.held ? [`Key ${i + 1} is not saved: ${problemOf(r)}`] : [])).join('\n')
  useEffect(() => {
    report(ids.id, heldText ? heldText.split('\n').map((message) => ({ path, message })) : [])
  }, [report, ids.id, heldText, path])
  useEffect(() => () => report(ids.id, []), [report, ids.id])
  const addButton = useRef<HTMLButtonElement>(null)
  const keyInputs = useRef(new Map<number, HTMLInputElement>())
  const focusNext = useRef<number | 'add' | null>(null)
  useEffect(() => {
    const f = focusNext.current
    if (f === null) return
    focusNext.current = null
    if (f === 'add') addButton.current?.focus()
    else keyInputs.current.get(f)?.focus()
  })

  // commit settles rows (edited: the row whose key was just typed) and
  // writes the rows not held, in order.
  const commit = (rows: Row[], edited?: number) => {
    const next = settle(rows, edited)
    setRows(next)
    let obj: Record<string, unknown> = {}
    for (const r of next) if (!r.held) obj = withKey(obj, r.key, r.value)
    if (value === undefined) made.current = true
    const out = made.current && !field.required && Object.keys(obj).length === 0 ? undefined : obj
    sent.current = out
    onChange(out)
  }

  return (
    <Group
      field={field}
      ids={ids}
      inArray={inArray}
      actions={
        <div>
          <Button
            ref={addButton}
            variant="outline"
            size="sm"
            disabled={disabled}
            onClick={() => {
              const row = { id: nextId++, key: '', value: blank(values), loaded: false, held: true }
              focusNext.current = row.id
              commit([...rows, row])
            }}
          >
            <Plus aria-hidden />
            Add
          </Button>
        </div>
      }
    >
      {rows.length === 0 && <p className="text-[11px] text-muted-foreground">No entries.</p>}
      {rows.map((r, i) => {
        const problem = problemOf(r)
        const errorId = `${ids.id}-k${r.id}`
        return (
          <div key={r.id} className="grid grid-cols-[minmax(0,2fr)_minmax(0,3fr)_auto] items-start gap-2">
            <div className="grid min-w-0 gap-1.5">
              <Label htmlFor={`${ids.id}-key${r.id}`} className="text-xs">
                Key {i + 1}
              </Label>
              <Input
                id={`${ids.id}-key${r.id}`}
                ref={(el) => {
                  if (el) keyInputs.current.set(r.id, el)
                  else keyInputs.current.delete(r.id)
                }}
                className="font-mono"
                disabled={disabled}
                aria-invalid={problem ? true : undefined}
                aria-describedby={problem ? errorId : undefined}
                value={r.key}
                onChange={(e) => commit(rows.map((x) => (x.id === r.id ? { ...x, key: e.target.value, loaded: false } : x)), r.id)}
              />
              <Problems id={errorId} errors={problem ? [problem] : []} />
            </div>
            <div className="min-w-0">
              <Field
                field={{ ...values, key: r.key, title: `Value ${i + 1}`, required: true }}
                path={problem ? `${path}/-` : pointer(path, r.key)}
                value={r.value}
                inArray
                onChange={(nv) => {
                  if (nv !== undefined) commit(rows.map((x) => (x.id === r.id ? { ...x, value: nv } : x)))
                }}
              />
            </div>
            <div className="shrink-0 pt-5">
              <Button
                variant="ghost"
                size="icon"
                className="h-7 w-7"
                aria-label={`Remove row ${i + 1}`}
                disabled={disabled}
                onClick={() => {
                  focusNext.current = 'add'
                  commit(rows.filter((x) => x.id !== r.id))
                }}
              >
                <X aria-hidden />
              </Button>
            </div>
          </div>
        )
      })}
    </Group>
  )
}
