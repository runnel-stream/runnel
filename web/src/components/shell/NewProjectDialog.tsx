import { useState, type FormEvent, type ReactNode } from 'react'
import { useNavigate } from 'react-router-dom'
import { dnsLabelProblem } from '../../lib/names'
import { useCreateProject, useNodeClasses } from '../../lib/queries'
import { Button } from '../ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle, DialogTrigger } from '../ui/dialog'
import { Input } from '../ui/input'
import { Label } from '../ui/label'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select'
import { useToast } from '../ui/toast'

// The node class choice meaning "none named": not a DNS label, so no
// class can be called that.
const noClass = '-'

// NewProjectDialog creates a project, with an optional first environment
// (and its node class), and opens it.
export function NewProjectDialog({ trigger }: { trigger: ReactNode }) {
  const [open, setOpen] = useState(false)
  const [name, setName] = useState('')
  const [env, setEnv] = useState('dev')
  const [nodeClass, setNodeClass] = useState(noClass)
  const create = useCreateProject()
  const classes = useNodeClasses()
  const navigate = useNavigate()
  const { toast } = useToast()

  const project = name.trim()
  const first = env.trim()
  const nameProblem = dnsLabelProblem(project)
  const envProblem = dnsLabelProblem(first)
  const canCreate = !!project && !nameProblem && !envProblem && !create.isPending

  const onOpenChange = (o: boolean) => {
    if (create.isPending) return
    setOpen(o)
    if (o) {
      setName('')
      setEnv('dev')
      setNodeClass(noClass)
      create.reset()
    }
  }

  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (!canCreate) return
    const environments = first ? [{ name: first, ...(nodeClass !== noClass && { nodeClass }) }] : []
    create.mutate(
      { name: project, environments },
      {
        onSuccess: () => {
          setOpen(false)
          toast({ title: `Project ${project} created` })
          navigate(`/projects/${encodeURIComponent(project)}`)
        },
      },
    )
  }

  const classList = classes.data?.nodeClasses ?? []

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogTrigger asChild>{trigger}</DialogTrigger>
      <DialogContent className="max-w-sm">
        <form onSubmit={submit} className="grid gap-4">
          <DialogHeader>
            <DialogTitle>New project</DialogTitle>
            <DialogDescription>A project holds environments, one namespace each.</DialogDescription>
          </DialogHeader>
          <Field id="new-project-name" label="Name" problem={nameProblem}>
            <Input
              id="new-project-name"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="cinelabs"
              autoFocus
              required
              aria-invalid={!!nameProblem}
              aria-describedby={nameProblem ? 'new-project-name-problem' : undefined}
            />
          </Field>
          <Field id="new-project-env" label="First environment" problem={envProblem} hint="Optional; leave empty to add environments later.">
            <Input
              id="new-project-env"
              value={env}
              onChange={(e) => setEnv(e.target.value)}
              placeholder="dev"
              aria-invalid={!!envProblem}
              aria-describedby={envProblem ? 'new-project-env-problem' : undefined}
            />
          </Field>
          <div className="grid gap-1.5">
            <Label htmlFor="new-project-class">Node class</Label>
            <Select value={nodeClass} onValueChange={setNodeClass} disabled={!first}>
              <SelectTrigger id="new-project-class">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={noClass}>None</SelectItem>
                {classList.map((c) => (
                  <SelectItem key={c.name} value={c.name}>
                    {c.name}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
            {classes.isError && <p className="text-[11px] text-muted-foreground">Node classes cannot be read: {classes.error.message}</p>}
          </div>
          {create.error && (
            <p role="alert" className="whitespace-pre-wrap break-words text-xs text-destructive">
              {create.error.message}
            </p>
          )}
          <DialogFooter>
            <Button variant="outline" type="button" onClick={() => onOpenChange(false)} disabled={create.isPending}>
              Cancel
            </Button>
            <Button type="submit" disabled={!canCreate}>
              Create
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}

function Field({ id, label, problem, hint, children }: { id: string; label: string; problem: string; hint?: string; children: ReactNode }) {
  return (
    <div className="grid gap-1.5">
      <Label htmlFor={id}>{label}</Label>
      {children}
      {problem ? (
        <p id={`${id}-problem`} className="text-[11px] text-destructive">
          {problem}
        </p>
      ) : (
        hint && <p className="text-[11px] text-muted-foreground">{hint}</p>
      )}
    </div>
  )
}
