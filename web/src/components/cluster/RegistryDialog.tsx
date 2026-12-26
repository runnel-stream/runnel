// RegistryDialog adds a RillRegistry or edits one. The url and insecure
// never change once made; repositories and hidden are replaced whole, so
// an edit sends every stored field, changed or not.
import { useEffect, useId, useState, type FormEvent } from 'react'
import { dnsLabelProblem } from '../../lib/names'
import { usePutRegistry } from '../../lib/queries'
import type { Registry } from '../../lib/types'
import { textareaClass } from '../editor/panelFields'
import { Button } from '../ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog'
import { Input } from '../ui/input'
import { Label } from '../ui/label'
import { Switch } from '../ui/switch'

interface RegistryDialogProps {
  open: boolean
  // The registry edited; none for a new one.
  registry?: Registry
  onClose: () => void
  // Called with the saved registry's name once the save succeeded;
  // created says whether it was a new one.
  onSaved: (name: string, created: boolean) => void
}

export function RegistryDialog({ open, registry, onClose, onSaved }: RegistryDialogProps) {
  const [saving, setSaving] = useState(false)
  return (
    <Dialog open={open} onOpenChange={(o) => !o && !saving && onClose()}>
      <DialogContent className="max-w-lg">
        {/* Outside the form, so that it stays while the dialog closes. */}
        <DialogHeader>
          <DialogTitle>{registry ? `Edit registry ${registry.name}` : 'Add registry'}</DialogTitle>
          <DialogDescription>A registry host and path that rills are scanned for and installed from.</DialogDescription>
        </DialogHeader>
        {/* The form lives only while the dialog is open. */}
        {open && <RegistryForm registry={registry} onPendingChange={setSaving} onCancel={onClose} onSaved={onSaved} />}
      </DialogContent>
    </Dialog>
  )
}

// lines is text as one path per line: trimmed, blank lines dropped.
function lines(text: string): string[] {
  return text
    .split('\n')
    .map((l) => l.trim())
    .filter((l) => l !== '')
}

// urlProblem is why url cannot be a registry url, "" when it can.
function urlProblem(url: string): string {
  if (url === '') return 'A url is required, such as ghcr.io/runnel-stream.'
  if (url.includes('://')) return 'Give the host and path without a scheme, such as ghcr.io/runnel-stream'
  return ''
}

interface RegistryFormProps {
  registry?: Registry
  onPendingChange: (pending: boolean) => void
  onCancel: () => void
  onSaved: (name: string, created: boolean) => void
}

function RegistryForm({ registry, onPendingChange, onCancel, onSaved }: RegistryFormProps) {
  const editing = !!registry
  const [name, setName] = useState('')
  const [url, setUrl] = useState(registry?.url ?? '')
  const [repositories, setRepositories] = useState((registry?.repositories ?? []).join('\n'))
  const [hidden, setHidden] = useState((registry?.hidden ?? []).join('\n'))
  const [insecure, setInsecure] = useState(registry?.insecure ?? false)
  const [problem, setProblem] = useState('')
  const put = usePutRegistry()
  const ids = useId()

  useEffect(() => {
    onPendingChange(put.isPending)
    return () => onPendingChange(false)
  }, [put.isPending, onPendingChange])

  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (put.isPending) return
    const regName = registry?.name ?? name.trim()
    const p = editing ? '' : regName === '' ? 'A name is required.' : dnsLabelProblem(regName) || urlProblem(url.trim())
    if (p) {
      setProblem(p)
      return
    }
    setProblem('')
    put.mutate(
      {
        name: regName,
        // On edit the stored url and insecure are sent as they are: the
        // server refuses any change of them.
        url: registry?.url ?? url.trim(),
        repositories: lines(repositories),
        hidden: lines(hidden),
        insecure: registry?.insecure ?? insecure,
      },
      { onSuccess: () => onSaved(regName, !editing) },
    )
  }

  const pathsField = (label: string, value: string, set: (v: string) => void, hint: string) => {
    const id = `${ids}-${label}`
    return (
      <div className="grid gap-1.5">
        <Label htmlFor={id}>{label}</Label>
        <textarea
          id={id}
          value={value}
          onChange={(e) => set(e.target.value)}
          rows={3}
          spellCheck={false}
          autoComplete="off"
          className={textareaClass}
          aria-describedby={`${id}-h`}
        />
        <p id={`${id}-h`} className="text-[11px] text-muted-foreground">
          {hint}
        </p>
      </div>
    )
  }

  return (
    <form onSubmit={submit} autoComplete="off" className="grid gap-4">
      {!editing && (
        <div className="grid gap-1.5">
          <Label htmlFor={`${ids}-name`}>Name</Label>
          <Input
            id={`${ids}-name`}
            value={name}
            onChange={(e) => setName(e.target.value)}
            spellCheck={false}
            autoComplete="off"
            className="h-8 font-mono text-xs"
          />
        </div>
      )}
      <div className="grid gap-1.5">
        <Label htmlFor={`${ids}-url`}>URL</Label>
        <Input
          id={`${ids}-url`}
          value={url}
          onChange={(e) => setUrl(e.target.value)}
          disabled={editing}
          placeholder="ghcr.io/runnel-stream"
          spellCheck={false}
          autoComplete="off"
          className="h-8 font-mono text-xs"
          aria-describedby={editing ? `${ids}-url-h` : undefined}
        />
        {editing && (
          <p id={`${ids}-url-h`} className="text-[11px] text-muted-foreground">
            The url cannot be changed; add another registry instead.
          </p>
        )}
      </div>
      {pathsField('Repositories', repositories, setRepositories, 'One repository path per line. Empty: every repository the registry lists.')}
      {pathsField('Hidden', hidden, setHidden, 'One repository path per line, left out of scans.')}
      <div className="flex items-center gap-2">
        <Switch id={`${ids}-insecure`} checked={insecure} onCheckedChange={setInsecure} disabled={editing} />
        <Label htmlFor={`${ids}-insecure`}>Insecure</Label>
        <span className="text-[11px] text-muted-foreground">
          {editing ? 'Cannot be changed.' : 'Read over plain HTTP, credentials included.'}
        </span>
      </div>
      {(problem || put.error) && (
        <p role="alert" className="whitespace-pre-wrap break-words text-xs text-destructive">
          {problem || put.error?.message}
        </p>
      )}
      <DialogFooter>
        <Button variant="outline" onClick={onCancel} disabled={put.isPending}>
          Cancel
        </Button>
        <Button type="submit" disabled={put.isPending}>
          Save
        </Button>
      </DialogFooter>
    </form>
  )
}
