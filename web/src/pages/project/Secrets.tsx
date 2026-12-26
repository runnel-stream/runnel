import { KeyRound, Plus, RefreshCw, Trash2, X } from 'lucide-react'
import { useEffect, useState, type FormEvent } from 'react'
import { ConfirmDialog } from '../../components/common/ConfirmDialog'
import { EmptyState } from '../../components/common/EmptyState'
import { ErrorState } from '../../components/common/ErrorState'
import { Loading } from '../../components/common/Loading'
import { Button } from '../../components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../../components/ui/dialog'
import { Input } from '../../components/ui/input'
import { Label } from '../../components/ui/label'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table'
import { useToast } from '../../components/ui/toast'
import { dnsSubdomainProblem, secretKeyProblem } from '../../lib/names'
import { useDeleteSecret, usePutSecret, useSecrets } from '../../lib/queries'
import { EnvNotReady, isReady, type TabProps } from './envState'

// Secret names with this prefix are Runnel's own (the API refuses them).
const reservedPrefix = 'runnel-'

// Secrets lists the Secrets this console made in the environment, by
// name only: values are write-only. A Secret is created or replaced
// whole, or deleted.
export function Secrets({ project, env }: TabProps) {
  const ready = isReady(env)
  const q = useSecrets(project.name, ready ? env.name : undefined)
  const del = useDeleteSecret()
  const { toast } = useToast()
  // The dialog open: null for none, "" for a new Secret, else the name
  // replaced.
  const [editing, setEditing] = useState<string | null>(null)
  // A save in flight: the dialog stays open until it is answered.
  const [saving, setSaving] = useState(false)

  if (!ready) return <EnvNotReady env={env} />
  if (q.isPending) return <Loading label="Loading secrets…" />
  if (q.isError) return <ErrorState title="Secrets cannot be read" error={q.error} onRetry={() => void q.refetch()} />

  const names = q.data.secrets
  const newButton = (
    <Button size="sm" onClick={() => setEditing('')}>
      <Plus />
      New secret
    </Button>
  )

  return (
    <div className="space-y-3">
      <div className="flex items-center justify-between gap-4">
        <p className="text-xs text-muted-foreground">
          Values are write-only: the console never shows them. Saving replaces the whole Secret. Only Secrets made here are listed.
        </p>
        {names.length > 0 && newButton}
      </div>
      {names.length === 0 ? (
        <EmptyState icon={KeyRound} title="No secrets" body={`Secrets that pipelines in ${env.name} refer to are made here.`} action={newButton} />
      ) : (
        <div className="rounded-lg border bg-card">
          <Table className="text-xs">
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead className="w-0">
                  <span className="sr-only">Actions</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {names.map((name) => (
                <TableRow key={name}>
                  <TableCell className="font-mono font-medium">{name}</TableCell>
                  <TableCell>
                    <div className="flex items-center justify-end gap-1">
                      <Button variant="ghost" size="sm" className="h-7" aria-label={`Replace ${name}`} onClick={() => setEditing(name)}>
                        <RefreshCw />
                        Replace
                      </Button>
                      <ConfirmDialog
                        title={`Delete secret "${name}"?`}
                        body={
                          <>
                            <p>
                              Secret {name} is deleted from {env.namespace || env.name}.
                            </p>
                            <p className="mt-2">Nodes that use it fail to start until it is saved again.</p>
                          </>
                        }
                        confirmLabel="Delete"
                        destructive
                        onConfirm={async () => {
                          await del.mutateAsync({ project: project.name, env: env.name, name })
                          toast({ title: `Secret "${name}" deleted in ${env.name}.` })
                        }}
                        trigger={
                          <Button variant="ghost" size="icon" className="h-7 w-7 text-muted-foreground hover:text-destructive" aria-label={`Delete ${name}`}>
                            <Trash2 />
                          </Button>
                        }
                      />
                    </div>
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </div>
      )}
      <Dialog open={editing !== null} onOpenChange={(o) => !o && !saving && setEditing(null)}>
        <DialogContent className="max-w-lg">
          {/* The form lives only while the dialog is open: closing it
              drops every value typed. */}
          {editing !== null && <SecretForm project={project.name} env={env.name} replacing={editing || undefined} onPendingChange={setSaving} onDone={() => setEditing(null)} />}
        </DialogContent>
      </Dialog>
    </div>
  )
}

interface KeyRow {
  id: number
  key: string
  value: string
}

interface SecretFormProps {
  project: string
  env: string
  // The name of the Secret replaced; none for a new one.
  replacing?: string
  // Told whether a save is in flight, false again when the form goes.
  onPendingChange: (pending: boolean) => void
  onDone: () => void
}

function nameProblem(name: string): string {
  if (name.startsWith(reservedPrefix)) return `Names starting with "${reservedPrefix}" are Runnel's own.`
  return dnsSubdomainProblem(name)
}

// SecretForm writes one Secret: its name and key/value rows. Values are
// typed into password fields, never prefilled, and dropped with the form.
function SecretForm({ project, env, replacing, onPendingChange, onDone }: SecretFormProps) {
  const [name, setName] = useState(replacing ?? '')
  const [rows, setRows] = useState<KeyRow[]>([{ id: 0, key: '', value: '' }])
  const [nextId, setNextId] = useState(1)
  const [problem, setProblem] = useState('')
  const put = usePutSecret()
  const { toast } = useToast()

  useEffect(() => {
    onPendingChange(put.isPending)
    return () => onPendingChange(false)
  }, [put.isPending, onPendingChange])

  const trimmed = name.trim()
  const nameIssue = nameProblem(trimmed)
  const setRow = (id: number, field: 'key' | 'value', v: string) => setRows((rs) => rs.map((r) => (r.id === id ? { ...r, [field]: v } : r)))

  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (put.isPending) return
    if (!trimmed || nameIssue) {
      setProblem(nameIssue || 'A name is required.')
      return
    }
    const data: Record<string, string> = {}
    for (const [i, r] of rows.entries()) {
      const k = r.key.trim()
      if (!k) {
        if (r.value) {
          setProblem(`Row ${i + 1} has a value but no key.`)
          return
        }
        continue
      }
      const keyIssue = secretKeyProblem(k)
      if (keyIssue) {
        setProblem(`Key ${k}: ${keyIssue}`)
        return
      }
      if (Object.hasOwn(data, k)) {
        setProblem(`Key ${k} appears twice.`)
        return
      }
      data[k] = r.value
    }
    const n = Object.keys(data).length
    if (n === 0) {
      setProblem('Add at least one key.')
      return
    }
    setProblem('')
    put.mutate(
      { project, env, name: trimmed, data },
      {
        onSuccess: () => {
          onDone()
          toast({ title: `Secret "${trimmed}" saved in ${env}.`, description: `${n} ${n === 1 ? 'key' : 'keys'}. Its values are not shown again.` })
        },
      },
    )
  }

  return (
    <form onSubmit={submit} autoComplete="off" className="grid gap-4">
      <DialogHeader>
        <DialogTitle>{replacing ? `Replace secret ${replacing}` : 'New secret'}</DialogTitle>
        <DialogDescription>
          {replacing
            ? 'Saving replaces the whole Secret: keys left out are removed. Its current values are never shown.'
            : 'Pipelines in this environment refer to a Secret by name. Values are write-only.'}
        </DialogDescription>
      </DialogHeader>
      <div className="grid gap-1.5">
        <Label htmlFor="secret-name">Name</Label>
        <Input
          id="secret-name"
          value={name}
          onChange={(e) => setName(e.target.value)}
          readOnly={!!replacing}
          required
          spellCheck={false}
          className="font-mono"
          aria-invalid={!!nameIssue}
          aria-describedby={nameIssue ? 'secret-name-problem' : undefined}
        />
        {nameIssue && (
          <p id="secret-name-problem" className="text-[11px] text-destructive">
            {nameIssue}
          </p>
        )}
      </div>
      <fieldset className="grid gap-2">
        <legend className="mb-1.5 text-sm font-medium">Keys</legend>
        {rows.map((r, i) => (
          <div key={r.id} className="flex items-center gap-2">
            <Input
              aria-label={`Key ${i + 1}`}
              placeholder="key"
              value={r.key}
              onChange={(e) => setRow(r.id, 'key', e.target.value)}
              spellCheck={false}
              className="w-44 font-mono"
            />
            <Input
              aria-label={`Value ${i + 1}`}
              placeholder="value"
              type="password"
              autoComplete="new-password"
              value={r.value}
              onChange={(e) => setRow(r.id, 'value', e.target.value)}
              className="flex-1 font-mono"
            />
            <Button
              variant="ghost"
              size="icon"
              aria-label={`Remove key ${i + 1}`}
              disabled={rows.length === 1}
              onClick={() => setRows((rs) => rs.filter((x) => x.id !== r.id))}
            >
              <X />
            </Button>
          </div>
        ))}
        <div>
          <Button
            variant="outline"
            size="sm"
            onClick={() => {
              setRows((rs) => [...rs, { id: nextId, key: '', value: '' }])
              setNextId((n) => n + 1)
            }}
          >
            <Plus />
            Add key
          </Button>
        </div>
      </fieldset>
      {(problem || put.error) && (
        <p role="alert" className="whitespace-pre-wrap break-words text-xs text-destructive">
          {problem || put.error?.message}
        </p>
      )}
      <DialogFooter>
        <Button variant="outline" onClick={onDone} disabled={put.isPending}>
          Cancel
        </Button>
        <Button type="submit" disabled={put.isPending || !!nameIssue}>
          Save
        </Button>
      </DialogFooter>
    </form>
  )
}
