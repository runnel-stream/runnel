import { useQueryClient } from '@tanstack/react-query'
import { Loader2 } from 'lucide-react'
import { useEffect, useState, type ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { ApiError } from '../../lib/api'
import { putBody, UNKNOWN_REVISION } from '../../lib/editor'
import { LAYOUT_KEY, type Doc } from '../../lib/pipelineDoc'
import { pipelineQuery, useProjects, usePutPipeline, type Precondition } from '../../lib/queries'
import type { BundleWriteResult } from '../../lib/types'
import { Button } from '../ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog'
import { Label } from '../ui/label'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select'

interface CopyToEnvDialogProps {
  project: string
  // The environment the pipeline is copied from.
  env: string
  name: string
  open: boolean
  onOpenChange: (open: boolean) => void
  // load gives the pipeline to copy, as saved; it rejects with the reason
  // when there is none to copy (the canvas's save failed).
  load: () => Promise<Doc>
}

const seg = encodeURIComponent

// Why a pipeline the operator found invalid is not copied, on the canvas
// and on the Pipelines tab alike.
export const NOT_VALID_TO_COPY = 'The pipeline is not valid; fix it before copying.'

// What the dialog is doing: choosing a target, working, asking to
// replace, or showing the target's answer.
type Step =
  | { kind: 'pick'; error?: string }
  | { kind: 'busy' }
  // revision: the object revision of the target's pipeline read for the
  // question; the replace is conditional on it.
  | { kind: 'confirm'; target: string; doc: Doc; targetHasLayout: boolean; revision: string }
  | { kind: 'done'; target: string; outcome: Outcome }

type Outcome =
  | { kind: 'applied' }
  | { kind: 'invalid'; message: string }
  | { kind: 'unapplied'; message: string }
  // A timeout or a lost connection: the write may have landed.
  | { kind: 'unknown'; message: string }
  // Refused: nothing was written.
  | { kind: 'refused'; message: string }

const errorText = (e: unknown) => (e instanceof Error ? e.message : String(e))

// CopyToEnvDialog copies a pipeline to another environment of its
// project under the same name, asking first when the name is taken there.
export function CopyToEnvDialog({ project, env, name, open, onOpenChange, load }: CopyToEnvDialogProps) {
  // While the copy is under way the dialog does not close (Esc, the
  // overlay, the close button), so that its answer is seen.
  const [busy, setBusy] = useState(false)
  const setOpen = (o: boolean) => {
    if (busy && !o) return
    onOpenChange(o)
  }
  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogContent className="max-w-md">
        <DialogHeader>
          <DialogTitle>Copy to environment</DialogTitle>
          <DialogDescription>
            Copies pipeline {name} from {env} to another environment of {project}, under the same name.
          </DialogDescription>
        </DialogHeader>
        {open && <CopyBody project={project} env={env} name={name} load={load} onBusy={setBusy} onClose={() => setOpen(false)} />}
      </DialogContent>
    </Dialog>
  )
}

interface CopyBodyProps extends Omit<CopyToEnvDialogProps, 'open' | 'onOpenChange'> {
  onBusy: (busy: boolean) => void
  onClose: () => void
}

function CopyBody({ project, env, name, load, onBusy, onClose }: CopyBodyProps) {
  const projects = useProjects()
  const client = useQueryClient()
  const put = usePutPipeline()
  const [step, setStepState] = useState<Step>({ kind: 'pick' })
  const setStep = (s: Step) => {
    setStepState(s)
    onBusy(s.kind === 'busy')
  }
  // A body taken away while busy leaves the dialog closable.
  useEffect(() => () => onBusy(false), [onBusy])
  const others = (projects.data?.find((p) => p.name === project)?.environments ?? []).map((e) => e.name).filter((e) => e !== env)
  const [picked, setTarget] = useState('')
  // The first other environment until one is picked.
  const target = others.includes(picked) ? picked : (others[0] ?? '')

  // write sends doc to target and turns its answer into an outcome; only
  // if the target still holds what was read (precondition), else it is
  // refused and nothing is written.
  const write = async (to: string, doc: Doc, targetHasLayout: boolean, precondition: Precondition) => {
    setStep({ kind: 'busy' })
    let outcome: Outcome
    try {
      const res: BundleWriteResult = await put.mutateAsync({ project, env: to, name, object: putBody(doc, targetHasLayout), precondition })
      if (!res.applied) outcome = { kind: 'unapplied', message: res.message || 'The applier has not applied it yet.' }
      else if (res.valid === false) outcome = { kind: 'invalid', message: res.validMessage || res.message }
      else outcome = { kind: 'applied' }
    } catch (e) {
      const status = e instanceof ApiError ? e.status : 0
      outcome = status === 504 || status === 0 ? { kind: 'unknown', message: errorText(e) } : { kind: 'refused', message: errorText(e) }
    }
    setStep({ kind: 'done', target: to, outcome })
  }

  const copy = async () => {
    const to = target
    if (!to) return
    setStep({ kind: 'busy' })
    let doc: Doc
    try {
      doc = await load()
    } catch (e) {
      setStep({ kind: 'pick', error: errorText(e) })
      return
    }
    let exists = false
    let targetHasLayout = false
    let revision: string | undefined
    try {
      const g = await client.fetchQuery({ ...pipelineQuery(project, to, name), staleTime: 0 })
      exists = true
      targetHasLayout = g.object.metadata.annotations?.[LAYOUT_KEY] !== undefined
      revision = g.objectRevision || undefined
    } catch (e) {
      if (!(e instanceof ApiError && e.status === 404)) {
        setStep({ kind: 'pick', error: errorText(e) })
        return
      }
    }
    // A free name is written only while it stays free; a taken one is
    // replaced only while it holds what was read, and never when the read
    // did not say what that is.
    if (!exists) await write(to, doc, false, null)
    else if (!revision) setStep({ kind: 'pick', error: UNKNOWN_REVISION })
    else setStep({ kind: 'confirm', target: to, doc, targetHasLayout, revision })
  }

  // A step under way or done is shown whatever the environments' list
  // does meanwhile (a failed refetch in the background).
  if (step.kind === 'busy') return <Working label="Copying…" />
  if (step.kind === 'confirm') {
    return (
      <>
        <div className="grid gap-1.5 text-sm">
          <p className="font-medium">{`Replace pipeline "${name}" in ${step.target}?`}</p>
          <p className="text-muted-foreground">The pipeline of that name there is overwritten with this one.</p>
        </div>
        <DialogFooter>
          <Button variant="outline" onClick={() => setStep({ kind: 'pick' })}>
            Back
          </Button>
          <Button variant="destructive" onClick={() => void write(step.target, step.doc, step.targetHasLayout, step.revision)}>
            Replace
          </Button>
        </DialogFooter>
      </>
    )
  }
  if (step.kind === 'done') return <Footer onClose={onClose} body={<Answer project={project} target={step.target} name={name} outcome={step.outcome} />} />

  if (projects.isPending) return <Working label="Loading environments…" />
  if (projects.isError && !projects.data) return <Footer onClose={onClose} body={<ErrorLine>{errorText(projects.error)}</ErrorLine>} />
  if (others.length === 0) return <Footer onClose={onClose} body={<p className="text-sm text-muted-foreground">This project has no other environment.</p>} />

  return (
    <>
      <div className="grid gap-1.5">
        <Label htmlFor="copy-target">Target environment</Label>
        <Select value={target} onValueChange={setTarget}>
          <SelectTrigger id="copy-target" aria-label="Target environment" className="h-9">
            <SelectValue placeholder="Choose…" />
          </SelectTrigger>
          <SelectContent>
            {others.map((e) => (
              <SelectItem key={e} value={e}>
                {e}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      </div>
      {step.error && <ErrorLine>{step.error}</ErrorLine>}
      <DialogFooter>
        <Button variant="outline" onClick={onClose}>
          Cancel
        </Button>
        <Button disabled={!target} onClick={() => void copy()}>
          Copy
        </Button>
      </DialogFooter>
    </>
  )
}

function Working({ label }: { label: string }) {
  return (
    <p role="status" className="flex items-center gap-2 text-sm text-muted-foreground">
      <Loader2 aria-hidden className="h-4 w-4 animate-spin" />
      {label}
    </p>
  )
}

function ErrorLine({ children }: { children: ReactNode }) {
  return (
    <p role="alert" className="whitespace-pre-wrap break-words text-xs text-destructive">
      {children}
    </p>
  )
}

function Footer({ body, onClose }: { body: ReactNode; onClose: () => void }) {
  return (
    <>
      {body}
      <DialogFooter>
        <Button onClick={onClose}>Done</Button>
      </DialogFooter>
    </>
  )
}

// Answer says what the target environment answered; every message is
// the server's text, shown as text.
function Answer({ project, target, name, outcome }: { project: string; target: string; name: string; outcome: Outcome }) {
  const link = (
    <Link to={`/projects/${seg(project)}/${seg(target)}/pipelines/${seg(name)}`} className="text-sm font-medium underline underline-offset-2">
      {`Open ${name} in ${target}`}
    </Link>
  )
  const detail = (lead: string, message: string, tone: 'warn' | 'error') => (
    <div className="grid gap-1 text-sm">
      <p>{lead}</p>
      <p className={tone === 'error' ? 'whitespace-pre-wrap break-words text-xs text-destructive' : 'whitespace-pre-wrap break-words text-xs text-amber-800 dark:text-amber-300'}>{message}</p>
    </div>
  )
  switch (outcome.kind) {
    case 'applied':
      return (
        <div role="status" className="grid gap-2">
          <p className="text-sm text-emerald-700 dark:text-emerald-400">{`Copied to ${target} and applied.`}</p>
          {link}
        </div>
      )
    case 'invalid':
      return (
        <div role="status" className="grid gap-2">
          {detail(`Copied to ${target}, but it is not valid there:`, outcome.message, 'error')}
          {link}
        </div>
      )
    case 'unapplied':
      return (
        <div role="status" className="grid gap-2">
          {detail(`Written to the bundle of ${target}, but not applied yet:`, outcome.message, 'warn')}
          {link}
        </div>
      )
    case 'unknown':
      return (
        <div role="status" className="grid gap-2">
          {detail('The copy may not have been applied:', outcome.message, 'warn')}
          {link}
        </div>
      )
    case 'refused':
      return (
        <div className="grid gap-1 text-sm">
          <p>{`Not copied to ${target}:`}</p>
          <ErrorLine>{outcome.message}</ErrorLine>
        </div>
      )
  }
}
