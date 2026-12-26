import { Blocks, ChevronDown, Download, Search } from 'lucide-react'
import { useState, type ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { RillDialog } from '../../components/cluster/RillDialog'
import { ScanDialog } from '../../components/cluster/ScanDialog'
import { Badge } from '../../components/common/Badge'
import { EmptyState } from '../../components/common/EmptyState'
import { ErrorState } from '../../components/common/ErrorState'
import { Loading } from '../../components/common/Loading'
import { Button } from '../../components/ui/button'
import { cn } from '../../components/ui/cn'
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuTrigger } from '../../components/ui/dropdown-menu'
import { Input } from '../../components/ui/input'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table'
import { useRegistries, useRills } from '../../lib/queries'
import type { Registry, RillSummary } from '../../lib/types'

const categories = [
  { value: '', label: 'All' },
  { value: 'source', label: 'Source' },
  { value: 'transform', label: 'Transform' },
  { value: 'sink', label: 'Sink' },
] as const

// matches says whether a rill's name, title or description holds text,
// in any case.
function matches(r: RillSummary, text: string) {
  const t = text.trim().toLowerCase()
  return !t || [r.name, r.title, r.description].some((s) => s.toLowerCase().includes(t))
}

// InstallMenu offers the registries to scan for rills to install; with
// none, a way to add one. When the registries cannot be read it says so
// rather than offering to add one.
function InstallMenu({ registries, failed, onScan }: { registries: Registry[]; failed: boolean; onScan(name: string): void }) {
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button size="sm">
          <Download />
          Install from registry
          <ChevronDown />
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end">
        {failed ? (
          <DropdownMenuItem disabled>Registries cannot be read</DropdownMenuItem>
        ) : registries.length === 0 ? (
          <DropdownMenuItem asChild>
            <Link to="/cluster/registries">Add a registry first</Link>
          </DropdownMenuItem>
        ) : (
          registries.map((r) => (
            <DropdownMenuItem key={r.name} className="font-mono" onSelect={() => onScan(r.name)}>
              {r.name}
            </DropdownMenuItem>
          ))
        )}
      </DropdownMenuContent>
    </DropdownMenu>
  )
}

// Rills lists the installed rills, each opening a dialog with the
// descriptor of one version. New ones are installed from a registry's
// scan. Titles and descriptions come from image labels: text only.
export function Rills() {
  const q = useRills()
  const registriesQ = useRegistries()
  const [text, setText] = useState('')
  const [category, setCategory] = useState('')
  const [selected, setSelected] = useState<string | null>(null)
  // The registry scanned is kept while its dialog closes, so that its
  // title does not blank out during the close animation.
  const [scanRegistry, setScanRegistry] = useState('')
  const [scanOpen, setScanOpen] = useState(false)

  if (q.isPending) return <Loading label="Loading rills…" />
  if (q.isError) return <ErrorState title="Rills cannot be read" error={q.error} onRetry={() => void q.refetch()} />

  const rills = q.data
  const registries = registriesQ.data ?? []
  // A failed refetch keeps the registries read before: only a list never
  // read counts as failed.
  const registriesFailed = registriesQ.isError && registriesQ.data === undefined
  const scan = (name: string) => {
    setScanRegistry(name)
    setScanOpen(true)
  }
  const shown = rills.filter((r) => matches(r, text) && (!category || r.category === category))

  let body: ReactNode
  if (rills.length === 0) {
    const action = registriesQ.isPending ? undefined : registriesFailed || registries.length > 0 ? (
      <InstallMenu registries={registries} failed={registriesFailed} onScan={scan} />
    ) : (
      <Button asChild size="sm" variant="outline">
        <Link to="/cluster/registries">Add a registry</Link>
      </Button>
    )
    body = <EmptyState icon={Blocks} title="No rills installed" body="Scan a registry to find and install rills." action={action} />
  } else {
    body = (
      <>
        <div className="flex items-center gap-3">
          <div className="relative w-72">
            <Search aria-hidden className="pointer-events-none absolute left-2.5 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground" />
            <Input aria-label="Search rills" placeholder="Search rills…" value={text} onChange={(e) => setText(e.target.value)} className="h-8 pl-8 text-sm" />
          </div>
          <div className="flex items-center gap-0.5 rounded-md border p-0.5" role="group" aria-label="Category">
            {categories.map((c) => {
              const on = category === c.value
              return (
                <button
                  key={c.label}
                  type="button"
                  aria-pressed={on}
                  onClick={() => setCategory(c.value)}
                  className={cn(
                    'h-7 rounded px-2 text-xs transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                    on ? 'bg-primary text-primary-foreground' : 'text-muted-foreground hover:bg-accent hover:text-accent-foreground',
                  )}
                >
                  {c.label}
                </button>
              )
            })}
          </div>
          <div className="ml-auto">
            <InstallMenu registries={registries} failed={registriesFailed} onScan={scan} />
          </div>
        </div>
        {shown.length === 0 ? (
          <EmptyState title="No rills match." />
        ) : (
          <div className="rounded-lg border bg-card">
            <Table className="text-xs">
              <TableHeader>
                <TableRow>
                  <TableHead>Name</TableHead>
                  <TableHead>Category</TableHead>
                  <TableHead>Latest version</TableHead>
                  <TableHead>Versions</TableHead>
                  <TableHead>Registry</TableHead>
                  <TableHead>Needs</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {shown.map((r) => (
                  <TableRow
                    key={r.name}
                    tabIndex={0}
                    className="cursor-pointer"
                    onClick={() => setSelected(r.name)}
                    onKeyDown={(e) => {
                      if (e.key === 'Enter' || e.key === ' ') {
                        e.preventDefault()
                        setSelected(r.name)
                      }
                    }}
                  >
                    <TableCell title={r.description || undefined}>
                      <div className="font-mono font-medium">{r.name}</div>
                      {r.title && r.title !== r.name && <div className="max-w-[24rem] break-words text-[11px] text-muted-foreground">{r.title}</div>}
                    </TableCell>
                    <TableCell>{r.category}</TableCell>
                    <TableCell className="font-mono">{r.versions[r.versions.length - 1]}</TableCell>
                    <TableCell>{r.versions.length}</TableCell>
                    <TableCell className="font-mono">{r.registry}</TableCell>
                    <TableCell>
                      <div className="flex items-center gap-1.5">
                        {r.needs.length > 0 ? <span>{[...new Set(r.needs.map((n) => n.kind))].join(', ')}</span> : !r.network && <span className="text-muted-foreground">—</span>}
                        {r.network && <Badge>network</Badge>}
                      </div>
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </div>
        )}
      </>
    )
  }

  return (
    <div className="space-y-3">
      {body}
      <RillDialog name={selected} onClose={() => setSelected(null)} />
      <ScanDialog registry={scanRegistry} open={scanOpen} onOpenChange={setScanOpen} />
    </div>
  )
}
