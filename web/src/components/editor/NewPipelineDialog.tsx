import { useState, type FormEvent, type ReactNode } from 'react'
import { useNavigate } from 'react-router-dom'
import { dnsSubdomainProblem } from '../../lib/names'
import { Button } from '../ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle, DialogTrigger } from '../ui/dialog'
import { Input } from '../ui/input'
import { Label } from '../ui/label'

interface NewPipelineDialogProps {
  project: string
  env: string
  // The names of the environment's pipelines, which a new one cannot take.
  existing: string[]
  trigger: ReactNode
}

const seg = encodeURIComponent

// NewPipelineDialog asks for a new pipeline's name and opens an empty
// canvas for it (?new=1); nothing is written until its first node is
// saved.
export function NewPipelineDialog({ project, env, existing, trigger }: NewPipelineDialogProps) {
  const [open, setOpen] = useState(false)
  const [name, setName] = useState('')
  const navigate = useNavigate()

  const value = name.trim()
  const problem = dnsSubdomainProblem(value) || (existing.includes(value) ? `${env} already has a pipeline named ${value}.` : '')
  const canCreate = !!value && !problem

  const onOpenChange = (o: boolean) => {
    setOpen(o)
    if (o) setName('')
  }

  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (!canCreate) return
    setOpen(false)
    navigate(`/projects/${seg(project)}/${seg(env)}/pipelines/${seg(value)}?new=1`)
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogTrigger asChild>{trigger}</DialogTrigger>
      <DialogContent className="max-w-sm">
        <form onSubmit={submit} className="grid gap-4">
          <DialogHeader>
            <DialogTitle>New pipeline</DialogTitle>
            <DialogDescription>An empty canvas opens; the pipeline is created in {env} when its first node is saved.</DialogDescription>
          </DialogHeader>
          <div className="grid gap-1.5">
            <Label htmlFor="new-pipeline-name">Name</Label>
            <Input
              id="new-pipeline-name"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="daily-import"
              autoFocus
              required
              aria-invalid={!!problem}
              aria-describedby={problem ? 'new-pipeline-name-problem' : undefined}
            />
            {problem && (
              <p id="new-pipeline-name-problem" className="text-[11px] text-destructive">
                {problem}
              </p>
            )}
          </div>
          <DialogFooter>
            <Button variant="outline" type="button" onClick={() => onOpenChange(false)}>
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
