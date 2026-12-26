import type { ReactNode } from 'react'
import { ApiError, refusal } from '../../lib/api'
import { useDeletePipeline } from '../../lib/queries'
import { useToast } from '../ui/toast'
import { ConfirmDialog } from './ConfirmDialog'

interface DeletePipelineDialogProps {
  project: string
  env: string
  name: string
  // A trigger element, or open and onOpenChange to control the dialog.
  trigger?: ReactNode
  open?: boolean
  onOpenChange?: (open: boolean) => void
  // Called before the delete is sent; the delete waits for it.
  before?: () => Promise<void>
  // Called after before: the object revision the delete is conditional on
  // (If-Match), the one of the open pipeline; undefined deletes whatever
  // is stored.
  revision?: () => string | undefined
  // When given, called once the delete has answered, unless it was
  // refused (see refused): a failed delete is then told in a toast instead
  // of in the dialog.
  after?: () => void
  // With after: called instead of it when the server definitely refused
  // the delete (a 4xx other than 404, 408 and 429), so nothing was
  // deleted.
  refused?: () => void
  // With after: called instead of refused when the delete was refused
  // because the pipeline was changed since its revision was read (412).
  changed?: () => void
}

// DeletePipelineDialog asks before a pipeline is removed from the
// environment's bundle, then removes it and says how the applier took it.
export function DeletePipelineDialog({ project, env, name, trigger, open, onOpenChange, before, revision, after, refused, changed }: DeletePipelineDialogProps) {
  const del = useDeletePipeline()
  const { toast } = useToast()

  // Every toast names the pipeline and its environment: it may be shown
  // after the person has moved on.
  const remove = async () => {
    await before?.()
    try {
      const r = await del.mutateAsync({ project, env, name, ifMatch: revision?.() })
      toast(
        r.applied
          ? { title: `Pipeline "${name}" deleted in ${env}.` }
          : { title: `Pipeline "${name}" removed from the bundle of ${env}.`, description: r.message || 'The applier has not applied it yet.' },
      )
    } catch (e) {
      const message = e instanceof Error ? e.message : String(e)
      if (!after) {
        // In the dialog: a refusal as the server put it, anything else as
        // possibly done.
        if (refusal(e)) throw e
        throw new Error(`Pipeline "${name}" may not have been deleted in ${env}: ${message}`)
      }
      if (e instanceof ApiError && e.status === 412) {
        toast({ title: `Pipeline "${name}" in ${env} was changed elsewhere; not deleted`, variant: 'destructive' })
        if (changed) changed()
        else refused?.()
        return
      }
      if (refused && refusal(e)) {
        toast({ title: `Pipeline "${name}" was not deleted in ${env}.`, description: message, variant: 'destructive' })
        refused()
        return
      }
      toast({ title: `Pipeline "${name}" may not have been deleted in ${env}.`, description: message, variant: 'destructive' })
    }
    after?.()
  }

  return (
    <ConfirmDialog
      title={`Delete pipeline "${name}"?`}
      body={
        <>
          <p>It is removed from the environment's bundle, and the applier deletes it from {env}.</p>
          <p className="mt-2">Runs that have started go on; queues that start it fail to start new runs.</p>
        </>
      }
      confirmLabel="Delete"
      destructive
      onConfirm={remove}
      trigger={trigger}
      open={open}
      onOpenChange={onOpenChange}
    />
  )
}
