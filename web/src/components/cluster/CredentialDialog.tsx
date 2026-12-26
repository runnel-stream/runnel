// CredentialDialog creates a Credential or edits one: its kind (fixed
// once made), source, grants, defaults and description. A PUT replaces
// every field it lists, so an edit sends the whole stored spec, changed
// or not. Material is written separately, in MaterialDialog.
import { useEffect, useId, useState, type FormEvent } from 'react'
import { credentialKinds, sourcesOf, specProblem } from '../../lib/credentials'
import { dnsLabelProblem } from '../../lib/names'
import { useProjects, usePutCredential } from '../../lib/queries'
import type { Credential, CredentialSource, CredentialSpec } from '../../lib/types'
import { LabelledSelect } from '../editor/panelFields'
import { Button } from '../ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog'
import { Input } from '../ui/input'
import { Label } from '../ui/label'

type Kind = Credential['kind']
type SourceType = CredentialSource['type']

interface CredentialDialogProps {
  open: boolean
  // The Credential edited; none for a new one.
  credential?: Credential
  onClose: () => void
  // Called with the PUT's answer once the save succeeded; created says
  // whether it was a new Credential.
  onSaved: (answer: Credential, created: boolean) => void
}

export function CredentialDialog({ open, credential, onClose, onSaved }: CredentialDialogProps) {
  // A save in flight: the dialog stays open until it is answered.
  const [saving, setSaving] = useState(false)
  return (
    <Dialog open={open} onOpenChange={(o) => !o && !saving && onClose()}>
      <DialogContent className="max-w-xl">
        {/* The form lives only while the dialog is open. */}
        {open && <CredentialForm credential={credential} onPendingChange={setSaving} onCancel={onClose} onSaved={onSaved} />}
      </DialogContent>
    </Dialog>
  )
}

interface CredentialFormProps {
  credential?: Credential
  onPendingChange: (pending: boolean) => void
  onCancel: () => void
  onSaved: (answer: Credential, created: boolean) => void
}

// toggled is list with name added (at the end) or removed.
function toggled(list: string[], name: string): string[] {
  return list.includes(name) ? list.filter((x) => x !== name) : [...list, name]
}

function CredentialForm({ credential, onPendingChange, onCancel, onSaved }: CredentialFormProps) {
  const editing = !!credential
  const [name, setName] = useState('')
  const [kind, setKind] = useState<Kind>(credential?.kind ?? 'gcp')
  const [sourceType, setSourceType] = useState<SourceType>(credential?.source.type ?? 'gcp-key')
  const [serviceAccount, setServiceAccount] = useState(credential?.source.serviceAccount ?? '')
  const [roleARN, setRoleARN] = useState(credential?.source.roleARN ?? '')
  const [externalID, setExternalID] = useState(credential?.source.externalID ?? '')
  const [region, setRegion] = useState(credential?.source.region ?? '')
  const [projects, setProjects] = useState<string[]>(credential?.projects ?? [])
  const [defaultFor, setDefaultFor] = useState<string[]>(credential?.defaultFor ?? [])
  const [description, setDescription] = useState(credential?.description ?? '')
  const [problem, setProblem] = useState('')
  const put = usePutCredential()
  const projectsQ = useProjects()
  const ids = useId()

  useEffect(() => {
    onPendingChange(put.isPending)
    return () => onPendingChange(false)
  }, [put.isPending, onPendingChange])

  const trimmed = name.trim()
  const nameIssue = editing ? '' : dnsLabelProblem(trimmed)
  const isAws = sourceType === 'aws-keys' || sourceType === 'aws-assume-role'

  // The install's projects, then any granted one that is no longer a
  // project: it stays listed (and checked) until unchecked. Only a read
  // list can say a project is gone; while it is pending or failed the
  // grants are listed unmarked.
  const known = projectsQ.data?.map((p) => p.name) ?? []
  const unlisted = projects.filter((p) => !known.includes(p))
  const gone = projectsQ.isSuccess ? unlisted : []
  const projectRows = [...known, ...unlisted]
  // Defaults offered: the granted projects, then any default no longer
  // granted, so that it can be seen and unchecked.
  const defaultRows = [...projectRows.filter((p) => projects.includes(p)), ...defaultFor.filter((p) => !projects.includes(p))]

  const spec = (): CredentialSpec => {
    const source: CredentialSource = { type: sourceType }
    if (sourceType === 'gcp-impersonate' && serviceAccount.trim()) source.serviceAccount = serviceAccount.trim()
    if (sourceType === 'aws-assume-role') {
      if (roleARN.trim()) source.roleARN = roleARN.trim()
      if (externalID.trim()) source.externalID = externalID.trim()
    }
    if (isAws && region.trim()) source.region = region.trim()
    return { kind, source, projects, defaultFor, description }
  }

  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (put.isPending) return
    const credName = credential?.name ?? trimmed
    if (!credName || nameIssue) {
      setProblem(nameIssue || 'A name is required.')
      return
    }
    const s = spec()
    const p = specProblem(s)
    if (p) {
      setProblem(p)
      return
    }
    setProblem('')
    put.mutate({ name: credName, spec: s }, { onSuccess: (answer) => onSaved(answer, !editing) })
  }

  const text = (label: string, value: string, set: (v: string) => void, hint?: string, placeholder?: string) => {
    const id = `${ids}-${label.replace(/\W+/g, '-')}`
    return (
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
  }

  const checkbox = (scope: string, project: string, checked: boolean, onToggle: () => void, note?: string) => {
    const id = `${ids}-${scope}-${project}`
    return (
      <div key={project} className="flex items-center gap-2 text-xs">
        <input id={id} type="checkbox" checked={checked} onChange={onToggle} className="h-3.5 w-3.5 accent-primary" />
        <label htmlFor={id} className="font-mono">
          {project}
        </label>
        {note && <span className="text-[11px] text-muted-foreground">{note}</span>}
      </div>
    )
  }

  return (
    <form onSubmit={submit} autoComplete="off" className="grid gap-4">
      <DialogHeader>
        <DialogTitle>{credential ? `Edit credential ${credential.name}` : 'New credential'}</DialogTitle>
        <DialogDescription>
          {credential
            ? 'Saving replaces the source, the projects, the defaults and the description. The material stays as written.'
            : 'After saving, write its material: it is never shown again.'}
        </DialogDescription>
      </DialogHeader>
      {!editing && (
        <div className="grid gap-1.5">
          <Label htmlFor={`${ids}-name`}>Name</Label>
          <Input
            id={`${ids}-name`}
            value={name}
            onChange={(e) => setName(e.target.value)}
            required
            spellCheck={false}
            className="h-8 font-mono text-xs"
            aria-invalid={!!nameIssue}
            aria-describedby={nameIssue ? `${ids}-name-problem` : undefined}
          />
          {nameIssue && (
            <p id={`${ids}-name-problem`} className="text-[11px] text-destructive">
              {nameIssue}
            </p>
          )}
        </div>
      )}
      <div className="grid gap-3 sm:grid-cols-2">
        <LabelledSelect
          label="Kind"
          value={kind}
          choices={credentialKinds.map((k) => [k, k])}
          onChange={(v) => {
            const k = v as Kind
            setKind(k)
            setSourceType(sourcesOf(k)[0])
          }}
          disabled={editing}
          hint={editing ? 'The kind cannot be changed; add another credential instead.' : undefined}
          mono
        />
        <LabelledSelect label="Source" value={sourceType} choices={sourcesOf(kind).map((s) => [s, s])} onChange={(v) => setSourceType(v as SourceType)} mono />
      </div>
      {sourceType === 'gcp-impersonate' &&
        text('Service account', serviceAccount, setServiceAccount, 'The service account the broker impersonates.', 'name@project.iam.gserviceaccount.com')}
      {sourceType === 'aws-assume-role' && (
        <div className="grid gap-3 sm:grid-cols-2">
          {text('Role ARN', roleARN, setRoleARN, undefined, 'arn:aws:iam::123456789012:role/name')}
          {text('External ID', externalID, setExternalID, 'Optional.')}
        </div>
      )}
      {isAws && text('Region', region, setRegion, 'Empty means the global endpoint (us-east-1).', 'eu-west-2')}
      <div className="grid gap-3 sm:grid-cols-2">
        <fieldset className="grid content-start gap-1.5">
          <legend className="mb-1.5 text-sm font-medium">Projects</legend>
          {projectsQ.isPending && <p className="text-[11px] text-muted-foreground">Loading projects…</p>}
          {projectsQ.isError && <p className="text-[11px] text-destructive">Projects cannot be read: {projectsQ.error.message}</p>}
          {projectRows.map((p) =>
            checkbox('project', p, projects.includes(p), () => setProjects((ps) => toggled(ps, p)), gone.includes(p) ? 'no longer a project' : undefined),
          )}
          {!projectsQ.isPending && projectRows.length === 0 && <p className="text-[11px] text-muted-foreground">This install has no projects.</p>}
        </fieldset>
        <fieldset className="grid content-start gap-1.5">
          <legend className="mb-1.5 text-sm font-medium">Default for</legend>
          {defaultRows.map((p) =>
            checkbox('default', p, defaultFor.includes(p), () => setDefaultFor((ds) => toggled(ds, p)), projects.includes(p) ? undefined : 'not granted'),
          )}
          {defaultRows.length === 0 && <p className="text-[11px] text-muted-foreground">Check a project first.</p>}
        </fieldset>
      </div>
      <div className="grid gap-1.5">
        <Label htmlFor={`${ids}-description`}>Description</Label>
        <textarea
          id={`${ids}-description`}
          value={description}
          onChange={(e) => setDescription(e.target.value)}
          rows={2}
          className="flex w-full rounded-md border border-input bg-card px-3 py-2 text-xs shadow-sm placeholder:text-muted-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring/40"
        />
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
        <Button type="submit" disabled={put.isPending || !!nameIssue}>
          Save
        </Button>
      </DialogFooter>
    </form>
  )
}
