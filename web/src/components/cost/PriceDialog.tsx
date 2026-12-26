// PriceDialog adds an entry to the price list or edits one: its name, the
// node labels it selects machines by, its price per hour and whether the
// machines are shared with other products. Saving writes the whole list.
import { Minus, Plus } from 'lucide-react'
import { useId, useState, type FormEvent } from 'react'
import { entryNameProblem, perHourProblem } from '../../lib/cost'
import type { MachinePrice } from '../../lib/types'
import { Button } from '../ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog'
import { Input } from '../ui/input'
import { Label } from '../ui/label'
import { Switch } from '../ui/switch'
import { SaveError } from './SaveError'

// What the dialog is open for: a new entry (from a draft, perhaps made
// from a machine group) or an existing one, by its name.
export type PriceEditing = { kind: 'new'; draft: MachinePrice } | { kind: 'edit'; entry: MachinePrice }

// The CRD's limit of labels an entry selects by.
const maxLabels = 10

interface PriceDialogProps {
  editing: PriceEditing | null
  // The names of the other entries, which this one may not take.
  others: string[]
  onClose: () => void
  // Writes the entry; rejects with the write's error, shown in the dialog.
  onSave: (entry: MachinePrice) => Promise<unknown>
  // Reads the price list again, after a conflict.
  onReload: () => void
}

export function PriceDialog({ editing, others, onClose, onSave, onReload }: PriceDialogProps) {
  const [saving, setSaving] = useState(false)
  return (
    <Dialog open={editing !== null} onOpenChange={(o) => !o && !saving && onClose()}>
      <DialogContent className="max-w-xl">
        {/* The form lives only while the dialog is open. */}
        {editing && <PriceForm editing={editing} others={others} onSavingChange={setSaving} onCancel={onClose} onSave={onSave} onReload={onReload} />}
      </DialogContent>
    </Dialog>
  )
}

interface Row {
  key: string
  value: string
}

function rowsOf(sel: Record<string, string>): Row[] {
  const rows = Object.entries(sel).map(([key, value]) => ({ key, value }))
  return rows.length ? rows : [{ key: '', value: '' }]
}

// selectorOf reads the rows as a nodeSelector, or says what is wrong:
// rows left wholly empty are dropped; at least one must remain, each with
// a key, no key twice.
function selectorOf(rows: Row[]): { selector: Record<string, string> } | { error: string } {
  const filled = rows.map((r) => ({ key: r.key.trim(), value: r.value.trim() })).filter((r) => r.key || r.value)
  if (filled.length === 0) return { error: 'Select machines by at least one label.' }
  const selector: Record<string, string> = {}
  for (const [i, r] of filled.entries()) {
    if (!r.key) return { error: `Label ${i + 1} has a value but no key.` }
    if (r.key in selector) return { error: `The label ${r.key} is given twice.` }
    selector[r.key] = r.value
  }
  return { selector }
}

interface PriceFormProps {
  editing: PriceEditing
  others: string[]
  onSavingChange: (saving: boolean) => void
  onCancel: () => void
  onSave: (entry: MachinePrice) => Promise<unknown>
  onReload: () => void
}

function PriceForm({ editing, others, onSavingChange, onCancel, onSave, onReload }: PriceFormProps) {
  const start = editing.kind === 'new' ? editing.draft : editing.entry
  const [name, setName] = useState(start.name)
  const [rows, setRows] = useState<Row[]>(() => rowsOf(start.nodeSelector))
  const [perHour, setPerHour] = useState(start.perHour)
  const [shared, setShared] = useState(!!start.shared)
  const [problem, setProblem] = useState('')
  const [error, setError] = useState<unknown>(null)
  const [saving, setSaving] = useState(false)
  const ids = useId()

  const setRow = (i: number, r: Partial<Row>) => setRows((rs) => rs.map((x, j) => (j === i ? { ...x, ...r } : x)))

  const submit = async (e: FormEvent) => {
    e.preventDefault()
    if (saving) return
    const n = name.trim()
    const price = perHour.trim()
    const sel = selectorOf(rows)
    const p = entryNameProblem(n, others) || ('error' in sel ? sel.error : '') || perHourProblem(price)
    setProblem(p)
    setError(null)
    if (p || 'error' in sel) return
    const entry: MachinePrice = { name: n, nodeSelector: sel.selector, perHour: price }
    if (shared) entry.shared = true
    setSaving(true)
    onSavingChange(true)
    try {
      await onSave(entry)
    } catch (err) {
      setError(err)
    } finally {
      setSaving(false)
      onSavingChange(false)
    }
  }

  const field = (label: string, id: string, value: string, set: (v: string) => void, hint?: string, placeholder?: string) => (
    <div className="grid gap-1.5">
      <Label htmlFor={id}>{label}</Label>
      <Input
        id={id}
        value={value}
        onChange={(e) => set(e.target.value)}
        placeholder={placeholder}
        spellCheck={false}
        autoComplete="off"
        className="h-8 font-mono text-xs"
        aria-describedby={hint ? `${id}-h` : undefined}
      />
      {hint && (
        <p id={`${id}-h`} className="text-[11px] text-muted-foreground">
          {hint}
        </p>
      )}
    </div>
  )

  return (
    <form onSubmit={(e) => void submit(e)} autoComplete="off" className="grid gap-4">
      <DialogHeader>
        <DialogTitle>{editing.kind === 'edit' ? `Edit price ${editing.entry.name}` : 'New price'}</DialogTitle>
        <DialogDescription>
          A machine takes the first entry whose labels all match its own. A change applies from the next minute; past minutes keep their price.
        </DialogDescription>
      </DialogHeader>
      {field('Name', `${ids}-name`, name, setName, 'Lowercase letters, digits and "-"; shown with each cost.')}
      <fieldset className="grid gap-1.5">
        <legend className="mb-1.5 text-xs font-medium">Node labels</legend>
        {rows.map((r, i) => (
          <div key={i} className="flex items-center gap-1.5">
            <Input
              aria-label={`Label key ${i + 1}`}
              value={r.key}
              onChange={(e) => setRow(i, { key: e.target.value })}
              placeholder="node.kubernetes.io/instance-type"
              spellCheck={false}
              className="h-8 flex-1 font-mono text-xs"
            />
            <span aria-hidden className="text-muted-foreground">
              =
            </span>
            <Input
              aria-label={`Label value ${i + 1}`}
              value={r.value}
              onChange={(e) => setRow(i, { value: e.target.value })}
              spellCheck={false}
              className="h-8 flex-1 font-mono text-xs"
            />
            <Button
              type="button"
              variant="ghost"
              size="icon"
              className="h-8 w-8 shrink-0 text-muted-foreground"
              aria-label={`Remove label ${i + 1}`}
              disabled={rows.length === 1}
              onClick={() => setRows((rs) => rs.filter((_, j) => j !== i))}
            >
              <Minus />
            </Button>
          </div>
        ))}
        <div>
          <Button type="button" variant="outline" size="sm" className="h-7" disabled={rows.length >= maxLabels} onClick={() => setRows((rs) => [...rs, { key: '', value: '' }])}>
            <Plus />
            Add label
          </Button>
        </div>
      </fieldset>
      {field('Per hour', `${ids}-per-hour`, perHour, setPerHour, 'The price of one machine for one hour, such as 0.031.', '0.031')}
      <div className="grid gap-1.5">
        <div className="flex items-center gap-2">
          <Switch id={`${ids}-shared`} checked={shared} onCheckedChange={setShared} aria-describedby={`${ids}-shared-h`} />
          <Label htmlFor={`${ids}-shared`}>Shared</Label>
        </div>
        <p id={`${ids}-shared-h`} className="text-[11px] text-muted-foreground">
          Other products also run on these machines: a project pays only for what its pods reserve
        </p>
      </div>
      {problem && (
        <p role="alert" className="whitespace-pre-wrap break-words text-xs text-destructive">
          {problem}
        </p>
      )}
      {error !== null && (
        <SaveError
          error={error}
          onReload={() => {
            setError(null)
            onReload()
          }}
        />
      )}
      <DialogFooter>
        <Button type="button" variant="outline" onClick={onCancel} disabled={saving}>
          Cancel
        </Button>
        <Button type="submit" disabled={saving}>
          Save
        </Button>
      </DialogFooter>
    </form>
  )
}
