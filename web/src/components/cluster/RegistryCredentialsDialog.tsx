// RegistryCredentialsDialog writes a registry's pull credentials: the
// text of a ~/.docker/config.json. They are write-only: never prefilled,
// never shown again, never in a toast or an error line, and dropped with
// the form when the dialog closes.
import { useEffect, useId, useState, type FormEvent } from 'react'
import { usePutRegistryCredentials } from '../../lib/queries'
import { textareaClass } from '../editor/panelFields'
import { Button } from '../ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog'
import { Label } from '../ui/label'
import { useToast } from '../ui/toast'

interface RegistryCredentialsDialogProps {
  // The registry whose credentials are written; kept while the dialog
  // closes, so that its title stays.
  registry: string
  open: boolean
  onClose: () => void
}

export function RegistryCredentialsDialog({ registry, open, onClose }: RegistryCredentialsDialogProps) {
  const [saving, setSaving] = useState(false)
  return (
    <Dialog open={open} onOpenChange={(o) => !o && !saving && onClose()}>
      <DialogContent className="max-w-lg">
        {/* Outside the form, so that it stays while the dialog closes. */}
        <DialogHeader>
          <DialogTitle>Credentials of {registry}</DialogTitle>
          <DialogDescription>Pull credentials for scanning this registry and installing from it.</DialogDescription>
        </DialogHeader>
        {/* The form lives only while the dialog is open: closing it drops
            the text typed. */}
        {open && <CredentialsForm key={registry} registry={registry} onPendingChange={setSaving} onDone={onClose} />}
      </DialogContent>
    </Dialog>
  )
}

const isObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v)

// isDockerConfig says whether text is a JSON object with an auths object.
function isDockerConfig(text: string): boolean {
  try {
    const v: unknown = JSON.parse(text)
    return isObject(v) && isObject(v.auths)
  } catch {
    return false
  }
}

interface CredentialsFormProps {
  registry: string
  onPendingChange: (pending: boolean) => void
  onDone: () => void
}

function CredentialsForm({ registry, onPendingChange, onDone }: CredentialsFormProps) {
  const [text, setText] = useState('')
  const [problem, setProblem] = useState('')
  const put = usePutRegistryCredentials()
  const { toast } = useToast()
  const id = useId()

  useEffect(() => {
    onPendingChange(put.isPending)
    return () => onPendingChange(false)
  }, [put.isPending, onPendingChange])

  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (put.isPending) return
    if (!isDockerConfig(text)) {
      setProblem('This is not a Docker config with an auths object.')
      return
    }
    setProblem('')
    put.mutate(
      { name: registry, dockerconfigjson: text },
      {
        onSuccess: () => {
          onDone()
          toast({ title: `Credentials of ${registry} written.`, description: 'They are never shown again.' })
        },
      },
    )
  }

  return (
    <form onSubmit={submit} autoComplete="off" className="grid gap-4">
      <div className="grid gap-1.5">
        <Label htmlFor={id}>Docker config (the text of ~/.docker/config.json)</Label>
        <textarea
          id={id}
          value={text}
          onChange={(e) => setText(e.target.value)}
          rows={8}
          spellCheck={false}
          autoComplete="off"
          className={textareaClass}
        />
      </div>
      <p className="text-xs text-muted-foreground">Write-only: stored credentials are never shown. Writing replaces them.</p>
      {(problem || put.error) && (
        <p role="alert" className="whitespace-pre-wrap break-words text-xs text-destructive">
          {problem || put.error?.message}
        </p>
      )}
      <DialogFooter>
        <Button variant="outline" onClick={onDone} disabled={put.isPending}>
          Cancel
        </Button>
        <Button type="submit" disabled={put.isPending}>
          Write
        </Button>
      </DialogFooter>
    </form>
  )
}
