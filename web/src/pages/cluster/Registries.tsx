import { KeyRound, Package, Pencil, Plus, Trash2 } from 'lucide-react'
import { useState, type ReactNode } from 'react'
import { RegistryCredentialsDialog } from '../../components/cluster/RegistryCredentialsDialog'
import { RegistryDialog } from '../../components/cluster/RegistryDialog'
import { ScanDialog } from '../../components/cluster/ScanDialog'
import { Badge } from '../../components/common/Badge'
import { ConfirmDialog } from '../../components/common/ConfirmDialog'
import { EmptyState } from '../../components/common/EmptyState'
import { ErrorState } from '../../components/common/ErrorState'
import { Loading } from '../../components/common/Loading'
import { Button } from '../../components/ui/button'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table'
import { useToast } from '../../components/ui/toast'
import { Tooltip } from '../../components/ui/tooltip'
import { useDeleteRegistry, useRegistries } from '../../lib/queries'
import type { Registry } from '../../lib/types'

// Registries lists the RillRegistries rills are found in and installed
// from, with a scan of each. Pull credentials are write-only: only
// whether they are set is shown.
export function Registries() {
  const q = useRegistries()
  const del = useDeleteRegistry()
  const { toast } = useToast()
  // Each dialog's registry is kept apart from its open flag, so that it
  // stays while the dialog closes and its title does not blank out
  // during the close animation. The registry dialog's is undefined for a
  // new one.
  const [editing, setEditing] = useState<Registry>()
  const [editOpen, setEditOpen] = useState(false)
  const [credentials, setCredentials] = useState('')
  const [credentialsOpen, setCredentialsOpen] = useState(false)
  const [scanning, setScanning] = useState('')
  const [scanOpen, setScanOpen] = useState(false)
  const [removing, setRemoving] = useState<string | null>(null)

  if (q.isPending) return <Loading label="Loading registries…" />
  if (q.isError) return <ErrorState title="Registries cannot be read" error={q.error} onRetry={() => void q.refetch()} />

  const registries = q.data
  const edit = (r: Registry | undefined) => {
    setEditing(r)
    setEditOpen(true)
  }
  const addButton = (
    <Button size="sm" onClick={() => edit(undefined)}>
      <Plus />
      Add registry
    </Button>
  )

  const action = (label: string, tip: string, icon: ReactNode, onClick: () => void, className?: string) => (
    <Tooltip label={tip}>
      <Button variant="ghost" size="icon" className={className ?? 'h-7 w-7 text-muted-foreground'} aria-label={label} onClick={onClick}>
        {icon}
      </Button>
    </Tooltip>
  )

  return (
    <div className="space-y-3">
      <div className="flex items-center justify-between gap-4">
        <p className="text-xs text-muted-foreground">Registries are where rills are found. A scan reads image labels; it never pulls or runs an image.</p>
        {registries.length > 0 && addButton}
      </div>
      {registries.length === 0 ? (
        <EmptyState icon={Package} title="No registries" body="Add a registry to find and install rills." action={addButton} />
      ) : (
        <div className="rounded-lg border bg-card">
          <Table className="text-xs">
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>URL</TableHead>
                <TableHead>Repositories</TableHead>
                <TableHead>Access</TableHead>
                <TableHead className="w-0">
                  <span className="sr-only">Actions</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {registries.map((r) => (
                <TableRow key={r.name}>
                  <TableCell className="font-mono font-medium">{r.name}</TableCell>
                  <TableCell className="font-mono">{r.url}</TableCell>
                  <TableCell>
                    {r.repositories.length === 0 ? (
                      <span className="text-muted-foreground">all</span>
                    ) : (
                      <span title={r.repositories.join(', ')}>{r.repositories.length}</span>
                    )}
                  </TableCell>
                  <TableCell>
                    <div className="flex items-center gap-1">
                      {r.private && <Badge>private</Badge>}
                      {r.insecure && <Badge>insecure</Badge>}
                    </div>
                  </TableCell>
                  <TableCell>
                    <div className="flex items-center justify-end gap-1">
                      <Button
                        variant="ghost"
                        size="sm"
                        className="h-7"
                        aria-label={`Scan ${r.name}`}
                        onClick={() => {
                          setScanning(r.name)
                          setScanOpen(true)
                        }}
                      >
                        Scan
                      </Button>
                      {action(`Edit ${r.name}`, 'Edit', <Pencil />, () => edit(r))}
                      {action(`Set credentials of ${r.name}`, 'Set credentials', <KeyRound />, () => {
                        setCredentials(r.name)
                        setCredentialsOpen(true)
                      })}
                      {action(`Remove ${r.name}`, 'Remove', <Trash2 />, () => setRemoving(r.name), 'h-7 w-7 text-muted-foreground hover:text-destructive')}
                    </div>
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </div>
      )}
      <RegistryDialog
        open={editOpen}
        registry={editing}
        onClose={() => setEditOpen(false)}
        onSaved={(name, created) => {
          setEditOpen(false)
          toast({ title: created ? `Registry ${name} added.` : `Registry ${name} saved.` })
        }}
      />
      <RegistryCredentialsDialog registry={credentials} open={credentialsOpen} onClose={() => setCredentialsOpen(false)} />
      <ScanDialog registry={scanning} open={scanOpen} onOpenChange={setScanOpen} />
      <ConfirmDialog
        open={removing !== null}
        onOpenChange={(o) => !o && setRemoving(null)}
        title={`Remove registry ${removing ?? ''}?`}
        body="Its pull credentials are deleted with it. Rills installed from it must be removed first."
        confirmLabel="Remove"
        destructive
        onConfirm={async () => {
          if (removing === null) return
          const name = removing
          const answer = await del.mutateAsync({ name })
          // A pull secret Runnel did not make was left in place: the
          // answer's warning says so.
          toast({ title: `Registry ${name} removed.`, description: answer?.warning })
        }}
      />
    </div>
  )
}
