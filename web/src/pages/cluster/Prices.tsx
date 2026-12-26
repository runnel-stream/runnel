import { CircleDollarSign, Plus } from 'lucide-react'
import { useId, useState, type FormEvent } from 'react'
import { ConfirmDialog } from '../../components/common/ConfirmDialog'
import { EmptyState } from '../../components/common/EmptyState'
import { ErrorState } from '../../components/common/ErrorState'
import { Loading } from '../../components/common/Loading'
import { LineCost } from '../../components/cost/LineCost'
import { MachinesTable } from '../../components/cost/MachinesTable'
import { PriceDialog, type PriceEditing } from '../../components/cost/PriceDialog'
import { PriceListTable } from '../../components/cost/PriceListTable'
import { conflictText, isConflict, SaveError } from '../../components/cost/SaveError'
import { Button } from '../../components/ui/button'
import { Input } from '../../components/ui/input'
import { Label } from '../../components/ui/label'
import { useToast } from '../../components/ui/toast'
import { ApiError } from '../../lib/api'
import { priceDraftFor, pricedByList } from '../../lib/cost'
import { useCost, useCostMachines, usePriceList, usePutPriceList } from '../../lib/queries'
import type { MachinePrice, PriceList } from '../../lib/types'

// The currency a list without one is written with (the CRD's default).
const defaultCurrency = 'USD'

// The cost by line is read by the hour over the last day.
const lineRequest = { groupBy: 'line', step: '1h' }

// Prices is the cluster's price list, which says what its machines cost
// (the meter prices each minute by it), with the machine groups seen in
// the last day, a button to price one no entry matches, and the cluster's
// cost by line. Every change writes the whole list, refused when someone
// else changed it since it was read.
export function Prices() {
  const q = usePriceList()
  return (
    <div className="space-y-8">
      <section aria-labelledby="prices-list" className="space-y-3">
        <h2 id="prices-list" className="text-sm font-semibold">
          Price list
        </h2>
        {q.isPending ? (
          <Loading label="Loading the price list…" />
        ) : q.isError ? (
          <ErrorState title="The price list cannot be read" error={q.error} onRetry={() => void q.refetch()} />
        ) : (
          <PriceListEditor list={q.data} onReload={() => void q.refetch()} />
        )}
      </section>
      <CostByLine />
    </div>
  )
}

function PriceListEditor({ list, onReload }: { list: PriceList; onReload: () => void }) {
  const put = usePutPriceList()
  const { toast } = useToast()
  const [editing, setEditing] = useState<PriceEditing | null>(null)
  const [removing, setRemoving] = useState<string | null>(null)
  // A failed move or currency change, shown over the table.
  const [error, setError] = useState<unknown>(null)
  const machines = list.machines
  const currency = list.currency || defaultCurrency

  // write saves machines (and currency) as the whole list, at the revision
  // it was read at.
  const write = (next: MachinePrice[], cur = currency) => put.mutateAsync({ currency: cur, machines: next, revision: list.revision })

  // A write started from the page: its failure is shown over the table.
  const writeHere = async (next: MachinePrice[], cur?: string, done?: string) => {
    setError(null)
    try {
      await write(next, cur)
      if (done) toast({ title: done })
    } catch (e) {
      setError(e)
    }
  }

  const move = (i: number, delta: -1 | 1) => {
    const next = [...machines]
    ;[next[i], next[i + delta]] = [next[i + delta], next[i]]
    void writeHere(next)
  }

  const save = async (entry: MachinePrice) => {
    if (!editing) return
    let next: MachinePrice[]
    if (editing.kind === 'new') {
      next = [...machines, entry]
    } else {
      const i = machines.findIndex((m) => m.name === editing.entry.name)
      if (i < 0) throw new ApiError(412, conflictText)
      next = machines.map((m, j) => (j === i ? entry : m))
    }
    await write(next)
    setEditing(null)
    toast({ title: `Price ${entry.name} saved.` })
  }

  const remove = async () => {
    if (removing === null) return
    const name = removing
    try {
      await write(machines.filter((m) => m.name !== name))
      toast({ title: `Price ${name} removed.` })
    } catch (e) {
      // A conflict closes the dialog and is shown with Reload over the
      // table; any other failure stays in the dialog.
      if (!isConflict(e)) throw e
      setError(e)
    }
  }

  // The names an entry may not take: every other entry's.
  const editedName = editing?.kind === 'edit' ? editing.entry.name : undefined
  const others = machines.map((m) => m.name).filter((n) => n !== editedName)
  const addButton = (
    <Button size="sm" onClick={() => setEditing({ kind: 'new', draft: { name: '', nodeSelector: {}, perHour: '' } })}>
      <Plus />
      Add price
    </Button>
  )

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <p className="max-w-2xl text-xs text-muted-foreground">
          A machine takes the first entry, in this order, whose labels all match its own; a machine no entry matches has no price, and its time is
          recorded without money. A change applies from the next minute.
        </p>
        <CurrencyForm key={currency} currency={currency} busy={put.isPending} onSave={(c) => void writeHere(machines, c, `Currency set to ${c}.`)} />
      </div>
      {error !== null && (
        <SaveError
          error={error}
          onReload={() => {
            setError(null)
            onReload()
          }}
          className="rounded-md border border-destructive/30 bg-destructive/5 px-3 py-2"
        />
      )}
      {machines.length === 0 ? (
        <EmptyState icon={CircleDollarSign} title="No prices" body="Add a price for a group of machines, or set one from the machines seen below." action={addButton} />
      ) : (
        <>
          <PriceListTable
            machines={machines}
            busy={put.isPending}
            onEdit={(entry) => setEditing({ kind: 'edit', entry })}
            onRemove={(m) => setRemoving(m.name)}
            onMove={move}
          />
          <div>{addButton}</div>
        </>
      )}
      <MachinesSeen
        list={machines}
        onSetPrice={(draft) => setEditing({ kind: 'new', draft })}
      />
      <PriceDialog editing={editing} others={others} onClose={() => setEditing(null)} onSave={save} onReload={onReload} />
      <ConfirmDialog
        open={removing !== null}
        onOpenChange={(o) => !o && setRemoving(null)}
        title={`Remove price ${removing ?? ''}?`}
        body="Its machines take the next entry that matches them, or have no price. Past minutes keep the price they were recorded with."
        confirmLabel="Remove"
        destructive
        onConfirm={remove}
      />
    </div>
  )
}

// CurrencyForm edits the list's currency, a label only: nothing is
// converted.
function CurrencyForm({ currency, busy, onSave }: { currency: string; busy: boolean; onSave: (c: string) => void }) {
  const [value, setValue] = useState(currency)
  const id = useId()
  const v = value.trim()
  const valid = v.length >= 1 && v.length <= 8
  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (valid && v !== currency) onSave(v)
  }
  return (
    <form onSubmit={submit} className="flex items-end gap-2">
      <div className="grid gap-1.5">
        <Label htmlFor={id}>Currency</Label>
        <Input id={id} value={value} onChange={(e) => setValue(e.target.value)} maxLength={8} spellCheck={false} className="h-8 w-24 font-mono text-xs" aria-describedby={`${id}-h`} />
      </div>
      <Button type="submit" variant="outline" size="sm" className="h-8" disabled={busy || !valid || v === currency}>
        Save currency
      </Button>
      <span id={`${id}-h`} className="sr-only">
        A label only; nothing is converted.
      </span>
    </form>
  )
}

// MachinesSeen lists the machine groups of the last day, each with the
// entry that priced it; one without offers Set price, which opens a new
// entry selecting its instance type (and spot label). A group an entry of
// list already prices (its points of past minutes say no price) says it
// is priced from the next minute instead, so that it is not priced twice.
function MachinesSeen({ list, onSetPrice }: { list: MachinePrice[]; onSetPrice: (draft: MachinePrice) => void }) {
  const q = useCostMachines()
  const taken = list.map((m) => m.name)
  const label = 'Machines seen (last 24 hours)'
  return (
    <section aria-labelledby="prices-seen" className="space-y-2 pt-3">
      <h2 id="prices-seen" className="text-sm font-semibold">
        {label}
      </h2>
      {q.isPending ? (
        <Loading label="Loading machines…" />
      ) : q.isError ? (
        <ErrorState title="Machines cannot be read" error={q.error} onRetry={() => void q.refetch()} />
      ) : q.data.groups.length === 0 ? (
        <p className="text-xs text-muted-foreground">No machines recorded in the last 24 hours.</p>
      ) : (
        <MachinesTable
          label={label}
          currency={q.data.currency}
          groups={q.data.groups}
          action={(g) =>
            g.machineGroup ? null : pricedByList(list, g) ? (
              <span className="whitespace-nowrap text-muted-foreground">priced from the next minute</span>
            ) : (
              <Button variant="outline" size="sm" className="h-7" aria-label={`Set price for ${g.instanceType}`} onClick={() => onSetPrice(priceDraftFor(g, taken))}>
                Set price
              </Button>
            )
          }
        />
      )}
    </section>
  )
}

// CostByLine is the cluster's cost of the last day by line: projects,
// system and idle.
function CostByLine() {
  const q = useCost(lineRequest)
  const label = 'Cost by line (last 24 hours)'
  return (
    <section aria-labelledby="prices-lines" className="space-y-2">
      <h2 id="prices-lines" className="text-sm font-semibold">
        {label}
      </h2>
      <p className="text-xs text-muted-foreground">
        Projects is their runs' pods' share of the machines they ran on, the unreserved part of a machine included; system is Runnel's own pods'
        share, likewise; idle is the whole time of a machine kept for Runnel that no Runnel pod ran on. On a shared machine each pod pays only for
        what it reserved, and nothing is idle.
      </p>
      {q.isPending ? (
        <Loading label="Loading cost…" />
      ) : q.isError ? (
        <ErrorState title="Cost cannot be read" error={q.error} onRetry={() => void q.refetch()} />
      ) : (
        <LineCost answer={q.data} label={label} />
      )}
    </section>
  )
}
