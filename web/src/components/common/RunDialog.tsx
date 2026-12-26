import { Play, TriangleAlert } from 'lucide-react'
import { useState, type FormEvent } from 'react'
import { useNavigate } from 'react-router-dom'
import { usePipeline, useStartRun } from '../../lib/queries'
import type { PipelineGet } from '../../lib/types'
import { Button } from '../ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog'
import { useToast } from '../ui/toast'
import { ErrorState } from './ErrorState'
import { Loading } from './Loading'
import { draftOf, holdsMasked, ParamsForm, sensitiveIn, paramsOf, rebaseDraft, type ParamsDraft, type ParamsErrors } from './ParamsForm'

interface RunDialogProps {
  project: string
  env: string
  pipeline: string
  open: boolean
  onOpenChange: (open: boolean) => void
  // Params the form starts from (a run's, for running it again) instead
  // of the schema's defaults. Sensitive params and masked values start
  // empty and must be typed again.
  initialParams?: Record<string, unknown>
}

// RunDialog starts a run of a pipeline with params typed into a form
// made from its params schema, then opens the run. The console marks the
// run as started from the console itself (no via is sent).
export function RunDialog({ project, env, pipeline, open, onOpenChange, initialParams }: RunDialogProps) {
  const q = usePipeline(project, env, open ? pipeline : undefined)
  const start = useStartRun()

  const setOpen = (o: boolean) => {
    if (start.isPending) return
    if (!o) start.reset()
    onOpenChange(o)
  }

  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogContent className="max-w-lg">
        <DialogHeader>
          <DialogTitle>Run {pipeline}</DialogTitle>
          <DialogDescription>Starts a run of this pipeline in {env}.</DialogDescription>
        </DialogHeader>
        {q.isPending ? (
          <Loading label="Loading pipeline…" className="py-6" />
        ) : q.isError ? (
          <ErrorState title="The pipeline cannot be read" error={q.error} onRetry={() => void q.refetch()} />
        ) : (
          <RunForm project={project} env={env} pipeline={pipeline} got={q.data} initialParams={initialParams} start={start} onCancel={() => setOpen(false)} onStarted={() => onOpenChange(false)} />
        )}
      </DialogContent>
    </Dialog>
  )
}

interface RunFormProps {
  project: string
  env: string
  pipeline: string
  got: PipelineGet
  initialParams?: Record<string, unknown>
  start: ReturnType<typeof useStartRun>
  onCancel: () => void
  onStarted: () => void
}

function RunForm({ project, env, pipeline, got, initialParams, start, onCancel, onStarted }: RunFormProps) {
  const schema = got.object.spec.params
  const [draft, setDraft] = useState<ParamsDraft>(() => draftOf(schema, initialParams))
  const [errors, setErrors] = useState<ParamsErrors>({})
  const [tried, setTried] = useState(false)
  // The schema the draft was made for. A refetch that changes the schema
  // (a new revision) keeps what was typed for the properties that remain.
  const [shown, setShown] = useState<unknown>(schema)
  if (shown !== schema && JSON.stringify(shown) !== JSON.stringify(schema)) {
    const next = rebaseDraft(shown, schema, draft)
    setShown(schema)
    setDraft(next)
    setErrors(tried ? paramsOf(schema, next).errors : {})
  }
  const navigate = useNavigate()
  const { toast } = useToast()
  const invalid = got.valid === false
  // Params of the run that start empty: masked in its record (at any
  // depth), or sensitive in the schema now.
  const masked = !!initialParams && Object.entries(initialParams).some(([k, v]) => holdsMasked(v) || sensitiveIn(schema, k))

  // Once a start was tried, problems follow the typing.
  const change = (d: ParamsDraft) => {
    setDraft(d)
    if (tried) setErrors(paramsOf(schema, d).errors)
  }

  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (invalid || start.isPending) return
    setTried(true)
    const r = paramsOf(schema, draft)
    setErrors(r.errors)
    if (Object.keys(r.errors).length > 0) return
    start.mutate(
      { project, env, pipeline, params: r.params },
      {
        onSuccess: (a) => {
          // The params leave the mutation's variables at once, even while
          // the caller keeps the dialog mounted.
          start.reset()
          onStarted()
          toast({ title: `Run ${a.name} started` })
          navigate(`/projects/${encodeURIComponent(project)}/${encodeURIComponent(env)}/runs/${encodeURIComponent(a.name)}`)
        },
      },
    )
  }

  return (
    <form onSubmit={submit} className="grid gap-4" noValidate>
      {invalid ? (
        <div role="status" className="flex gap-2 rounded-md border border-destructive/30 bg-destructive/5 px-3 py-2 text-xs text-destructive">
          <TriangleAlert aria-hidden className="mt-px h-3.5 w-3.5 shrink-0" />
          <span className="whitespace-pre-wrap break-words">The operator found this pipeline invalid: {got.message || 'no reason given'}</span>
        </div>
      ) : (
        got.valid === null && <p className="text-xs text-muted-foreground">The operator has not checked this pipeline yet; the run may be refused.</p>
      )}
      {masked && <p className="text-xs text-muted-foreground">Sensitive params are not copied from the run: type them again.</p>}
      <div className="max-h-[60vh] overflow-y-auto pr-1">
        <ParamsForm schema={schema} value={draft} onChange={change} errors={errors} />
      </div>
      {start.error && (
        <p role="alert" className="whitespace-pre-wrap break-words text-xs text-destructive">
          {start.error.message}
        </p>
      )}
      <DialogFooter>
        <Button variant="outline" onClick={onCancel} disabled={start.isPending}>
          Cancel
        </Button>
        <Button type="submit" disabled={invalid || start.isPending}>
          <Play />
          Start run
        </Button>
      </DialogFooter>
    </form>
  )
}
