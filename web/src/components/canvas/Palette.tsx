import { ArrowLeft, Box, RotateCw, Search } from 'lucide-react'
import { useEffect, useId, useMemo, useState, type FormEvent, type KeyboardEvent, type ReactNode } from 'react'
import type { RillSummary } from '../../lib/types'
import { Button } from '../ui/button'
import { cn } from '../ui/cn'
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from '../ui/dialog'
import { Input } from '../ui/input'
import { Label } from '../ui/label'
import { categoryColor } from './StepNode'

// What the palette adds: a rill at a version (<name>@<version>), or a
// custom image by its reference.
export type PaletteChoice = { rill: string } | { image: string }

interface PaletteProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  // The installed rills; undefined while they load or when they cannot be
  // read.
  rills: RillSummary[] | undefined
  loading: boolean
  error?: unknown
  onRetry?: () => void
  onPick: (choice: PaletteChoice) => void
}

// The categories in the order the palette shows them, with their group
// names; others follow by name, and a rill without one goes under Other.
const categoryOrder = ['source', 'transform', 'sink']
const categoryGroup: Record<string, string> = { source: 'Sources', transform: 'Transforms', sink: 'Sinks' }

function groupName(category: string): string {
  if (!category) return 'Other'
  return categoryGroup[category] ?? category.charAt(0).toUpperCase() + category.slice(1)
}

function rank(category: string): number {
  const i = categoryOrder.indexOf(category)
  return i >= 0 ? i : categoryOrder.length
}

// An entry of the list: a rill at its newest version, or the custom image.
interface Entry {
  key: string
  title: string
  detail: string
  description: string
  category: string
  // custom asks for the image reference first.
  choice: PaletteChoice | 'custom'
}

const custom: Entry = {
  key: 'custom',
  title: 'Custom image',
  detail: 'image',
  description: 'Any container image; its image, ports and config are set on the node.',
  category: '',
  choice: 'custom',
}

function matches(r: RillSummary, needle: string): boolean {
  if (!needle) return true
  return [r.name, r.title, r.description].some((s) => s.toLowerCase().includes(needle))
}

// groupsOf sorts the rills that match needle into category groups; each
// rill is offered at its newest version (versions are oldest first).
function groupsOf(rills: RillSummary[], needle: string): { name: string; entries: Entry[] }[] {
  const groups = new Map<string, { category: string; entries: Entry[] }>()
  for (const r of rills) {
    const newest = r.versions.at(-1)
    if (!newest || !matches(r, needle)) continue
    const name = groupName(r.category)
    const g = groups.get(name) ?? groups.set(name, { category: r.category, entries: [] }).get(name)!
    g.entries.push({
      key: r.name,
      title: r.title || r.name,
      detail: `${r.name}@${newest}`,
      description: r.description,
      category: r.category,
      choice: { rill: `${r.name}@${newest}` },
    })
  }
  return [...groups.entries()]
    .sort(([an, a], [bn, b]) => rank(a.category) - rank(b.category) || an.localeCompare(bn))
    .map(([name, g]) => ({ name, entries: g.entries }))
}

// Palette is the search over installed rills that adds a node: rills
// grouped by category, each with its title and description, and a custom
// image, whose reference it then asks for. Typing filters by name, title
// and description; the arrows move, Enter picks, Escape closes.
export function Palette({ open, onOpenChange, rills, loading, error, onRetry, onPick }: PaletteProps) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-lg gap-3 p-0" aria-describedby={undefined}>
        {open && (
          <PaletteBody
            rills={rills}
            loading={loading}
            error={error}
            onRetry={onRetry}
            onPick={(c) => {
              onPick(c)
              onOpenChange(false)
            }}
          />
        )}
      </DialogContent>
    </Dialog>
  )
}

function PaletteBody({ rills, loading, error, onRetry, onPick }: Omit<PaletteProps, 'open' | 'onOpenChange'>) {
  const [filter, setFilter] = useState('')
  const [active, setActive] = useState(0)
  const [asking, setAsking] = useState(false)
  const ids = useId()
  const needle = filter.trim().toLowerCase()

  const groups = useMemo(() => [...groupsOf(rills ?? [], needle), { name: 'Custom', entries: [custom] }], [rills, needle])
  const entries = groups.flatMap((g) => g.entries)
  const optionId = (e: Entry) => `${ids}-${e.key}`
  const current = entries[Math.min(active, entries.length - 1)]

  useEffect(() => {
    if (current) document.getElementById(optionId(current))?.scrollIntoView({ block: 'nearest' })
  })

  const onKeyDown = (e: KeyboardEvent<HTMLInputElement>) => {
    if (e.key === 'ArrowDown') {
      e.preventDefault()
      setActive((i) => Math.min(i + 1, entries.length - 1))
    } else if (e.key === 'ArrowUp') {
      e.preventDefault()
      setActive((i) => Math.max(i - 1, 0))
    } else if (e.key === 'Enter') {
      e.preventDefault()
      if (current) choose(current)
    }
  }

  const choose = (e: Entry) => {
    if (e.choice === 'custom') setAsking(true)
    else onPick(e.choice)
  }

  if (asking) return <ImageStep onBack={() => setAsking(false)} onPick={onPick} />

  const rillCount = groups.length - 1
  let note: ReactNode = null
  if (loading) note = <p className="px-4 py-3 text-xs text-muted-foreground">Loading rills…</p>
  else if (error !== undefined && error !== null) {
    note = (
      <div role="alert" className="flex items-center gap-2 px-4 py-3 text-xs text-destructive">
        <span className="min-w-0 flex-1 break-words">Rills cannot be read: {error instanceof Error ? error.message : String(error)}</span>
        {onRetry && (
          <Button variant="outline" size="sm" onClick={onRetry}>
            <RotateCw />
            Retry
          </Button>
        )}
      </div>
    )
  } else if ((rills ?? []).length === 0) note = <p className="px-4 py-3 text-xs text-muted-foreground">No rills are installed.</p>
  else if (rillCount === 0) note = <p className="px-4 py-3 text-xs text-muted-foreground">No rill matches “{filter.trim()}”.</p>

  return (
    <>
      <DialogHeader className="px-4 pt-4">
        <DialogTitle>Add a node</DialogTitle>
        <DialogDescription className="sr-only">Pick an installed rill or a custom image.</DialogDescription>
      </DialogHeader>
      <div className="relative mx-4">
        <Search aria-hidden className="absolute left-2.5 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
        <input
          role="combobox"
          aria-label="Search rills"
          aria-expanded
          aria-controls={`${ids}-list`}
          aria-autocomplete="list"
          aria-activedescendant={current ? optionId(current) : undefined}
          autoFocus
          value={filter}
          onChange={(e) => {
            setFilter(e.target.value)
            setActive(0)
          }}
          onKeyDown={onKeyDown}
          placeholder="Search by name or what it does"
          className="flex h-9 w-full rounded-md border border-input bg-card pl-8 pr-3 text-sm shadow-sm placeholder:text-muted-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring/40"
        />
      </div>
      {note}
      <div id={`${ids}-list`} role="listbox" aria-label="Rills" className="max-h-[22rem] overflow-y-auto border-t px-2 pb-3 pt-1">
        {groups.map((g) =>
          g.entries.length === 0 ? null : (
            <div key={g.name} role="group" aria-label={g.name} className="pt-2">
              <div aria-hidden className="px-2 pb-1 text-[10px] font-semibold uppercase tracking-wider text-muted-foreground">
                {g.name}
              </div>
              {g.entries.map((e) => {
                const selected = e === current
                return (
                  <div
                    key={e.key}
                    id={optionId(e)}
                    role="option"
                    aria-selected={selected}
                    data-name={e.key}
                    onClick={() => choose(e)}
                    onMouseMove={() => setActive(entries.indexOf(e))}
                    className={cn('flex cursor-pointer gap-2.5 rounded-md px-2 py-1.5', selected && 'bg-accent')}
                  >
                    {e === custom ? (
                      <Box aria-hidden className="mt-0.5 h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                    ) : (
                      <span aria-hidden className="mt-1.5 h-2 w-2 shrink-0 rounded-full" style={{ background: categoryColor(e.category) }} />
                    )}
                    <div className="min-w-0 flex-1">
                      <div className="flex items-baseline gap-2">
                        <span className="truncate text-sm font-medium">{e.title}</span>
                        <span className="truncate font-mono text-[10px] text-muted-foreground">{e.detail}</span>
                      </div>
                      {e.description && <p className="line-clamp-2 text-xs text-muted-foreground">{e.description}</p>}
                    </div>
                  </div>
                )
              })}
            </div>
          ),
        )}
      </div>
    </>
  )
}

// ImageStep asks for a custom image's reference.
function ImageStep({ onBack, onPick }: { onBack: () => void; onPick: (choice: PaletteChoice) => void }) {
  const [image, setImage] = useState('')
  const value = image.trim()
  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (value) onPick({ image: value })
  }
  return (
    <form onSubmit={submit} className="grid gap-3 p-4">
      <DialogHeader>
        <DialogTitle>Add a node</DialogTitle>
        <DialogDescription>A custom image: its ports and config are set on the node.</DialogDescription>
      </DialogHeader>
      <div className="grid gap-1.5">
        <Label htmlFor="palette-image">Image reference</Label>
        <Input
          id="palette-image"
          value={image}
          onChange={(e) => setImage(e.target.value)}
          placeholder="ghcr.io/acme/shape:1.0"
          autoComplete="off"
          spellCheck={false}
          autoFocus
          required
          className="font-mono text-xs"
        />
      </div>
      <div className="flex justify-between gap-2">
        <Button type="button" variant="ghost" size="sm" onClick={onBack}>
          <ArrowLeft />
          Back to the list
        </Button>
        <Button type="submit" size="sm" disabled={!value}>
          Add
        </Button>
      </div>
    </form>
  )
}
