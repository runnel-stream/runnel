import { KeyRound, Pencil, Plus, ShieldCheck, Trash2, TriangleAlert } from 'lucide-react'
import { useState, type ReactNode } from 'react'
import { CredentialDialog } from '../../components/cluster/CredentialDialog'
import { MaterialDialog, type MaterialTarget } from '../../components/cluster/MaterialDialog'
import { ConfirmDialog } from '../../components/common/ConfirmDialog'
import { EmptyState } from '../../components/common/EmptyState'
import { ErrorState } from '../../components/common/ErrorState'
import { Loading } from '../../components/common/Loading'
import { Button } from '../../components/ui/button'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table'
import { useToast } from '../../components/ui/toast'
import { Tooltip } from '../../components/ui/tooltip'
import { formatAgo, formatTime } from '../../lib/format'
import { useCredentialList, useDeleteCredential } from '../../lib/queries'
import type { Credential } from '../../lib/types'

// At most this many project names are shown in a cell; the rest count.
const shownNames = 3

function Names({ names }: { names: string[] }) {
  if (names.length === 0) return <span className="text-muted-foreground">—</span>
  const rest = names.length - shownNames
  return (
    <span className="font-mono">
      {names.slice(0, shownNames).join(', ')}
      {rest > 0 && (
        <span className="ml-1 text-muted-foreground" title={names.join(', ')}>
          +{rest}
        </span>
      )}
    </span>
  )
}

function Ago({ time }: { time?: string }) {
  if (!time) return <span className="text-muted-foreground">—</span>
  return <span title={formatTime(time)}>{formatAgo(time)}</span>
}

// Credentials lists the install's Credentials: what each is, who may use
// it, and how its last mint went. Material is write-only: it is never
// shown, and nothing here says whether it was written.
export function Credentials() {
  const q = useCredentialList()
  const del = useDeleteCredential()
  const { toast } = useToast()
  // The credential dialog: null closed, 'new' for a new one, else the
  // Credential edited.
  const [editing, setEditing] = useState<Credential | 'new' | null>(null)
  const [material, setMaterial] = useState<MaterialTarget | null>(null)
  const [deleting, setDeleting] = useState<string | null>(null)

  if (q.isPending) return <Loading label="Loading credentials…" />
  if (q.isError) return <ErrorState title="Credentials cannot be read" error={q.error} onRetry={() => void q.refetch()} />

  const creds = q.data
  const newButton = (
    <Button size="sm" onClick={() => setEditing('new')}>
      <Plus />
      New credential
    </Button>
  )

  const saved = (answer: Credential, created: boolean) => {
    setEditing(null)
    if (answer.note) {
      toast({ title: answer.note, description: `Credential ${answer.name} saved.` })
      setMaterial({ name: answer.name, source: answer.source.type })
      return
    }
    if (created) {
      toast({ title: `Credential ${answer.name} created.` })
      if (answer.source.type !== 'gcp-impersonate') setMaterial({ name: answer.name, source: answer.source.type })
      return
    }
    toast({ title: `Credential ${answer.name} saved.` })
  }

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
        <p className="text-xs text-muted-foreground">
          Credentials let pipeline nodes reach cloud accounts. The broker mints short-lived access from them; the material is never shown.
        </p>
        {creds.length > 0 && newButton}
      </div>
      {creds.length === 0 ? (
        <EmptyState
          icon={ShieldCheck}
          title="No credentials"
          body="Add a credential to let pipeline nodes reach a cloud account or receive static values."
          action={newButton}
        />
      ) : (
        <div className="rounded-lg border bg-card">
          <Table className="text-xs">
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>Kind</TableHead>
                <TableHead>Source</TableHead>
                <TableHead>Projects</TableHead>
                <TableHead>Default for</TableHead>
                <TableHead>Last mint</TableHead>
                <TableHead>Last failure</TableHead>
                <TableHead className="w-0">
                  <span className="sr-only">Actions</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {creds.map((c) => {
                const detail = c.source.serviceAccount || c.source.roleARN
                return (
                  <TableRow key={c.name}>
                    <TableCell className="font-mono font-medium" title={c.description || undefined}>
                      {c.name}
                    </TableCell>
                    <TableCell>{c.kind}</TableCell>
                    <TableCell>
                      <div className="flex items-center gap-1.5">
                        <span className="font-mono">{c.source.type}</span>
                        {c.warning && (
                          <Tooltip label={c.warning}>
                            <span role="img" aria-label={c.warning} tabIndex={0} className="text-amber-600 dark:text-amber-500">
                              <TriangleAlert aria-hidden className="h-3.5 w-3.5" />
                            </span>
                          </Tooltip>
                        )}
                      </div>
                      {detail && (
                        <div className="max-w-[14rem] truncate font-mono text-[11px] text-muted-foreground" title={detail}>
                          {detail}
                        </div>
                      )}
                    </TableCell>
                    <TableCell>
                      <Names names={c.projects} />
                    </TableCell>
                    <TableCell>
                      <Names names={c.defaultFor} />
                    </TableCell>
                    <TableCell className="whitespace-nowrap">
                      <Ago time={c.status.lastMint} />
                    </TableCell>
                    <TableCell>
                      {c.status.lastFailure ? (
                        <>
                          <div className="max-w-[16rem] truncate text-destructive" title={c.status.lastFailure}>
                            {c.status.lastFailure}
                          </div>
                          {c.status.lastFailureTime && (
                            <div className="text-[11px] text-muted-foreground">
                              <Ago time={c.status.lastFailureTime} />
                            </div>
                          )}
                        </>
                      ) : (
                        <span className="text-muted-foreground">—</span>
                      )}
                    </TableCell>
                    <TableCell>
                      <div className="flex items-center justify-end gap-1">
                        {action(`Edit ${c.name}`, 'Edit', <Pencil />, () => setEditing(c))}
                        {action(`Set material of ${c.name}`, 'Set material', <KeyRound />, () => setMaterial({ name: c.name, source: c.source.type }))}
                        {action(`Delete ${c.name}`, 'Delete', <Trash2 />, () => setDeleting(c.name), 'h-7 w-7 text-muted-foreground hover:text-destructive')}
                      </div>
                    </TableCell>
                  </TableRow>
                )
              })}
            </TableBody>
          </Table>
        </div>
      )}
      <CredentialDialog
        open={editing !== null}
        credential={editing === 'new' || editing === null ? undefined : editing}
        onClose={() => setEditing(null)}
        onSaved={saved}
      />
      <MaterialDialog target={material} onClose={() => setMaterial(null)} />
      <ConfirmDialog
        open={deleting !== null}
        onOpenChange={(o) => !o && setDeleting(null)}
        title={`Delete credential ${deleting ?? ''}?`}
        body="Pipelines that name it become invalid. Live runs that use it must end first."
        confirmLabel="Delete"
        destructive
        onConfirm={async () => {
          if (deleting === null) return
          const name = deleting
          await del.mutateAsync({ name })
          toast({ title: `Credential ${name} deleted.` })
        }}
      />
    </div>
  )
}
