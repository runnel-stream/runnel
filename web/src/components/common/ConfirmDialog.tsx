import { useEffect, useState, type ReactNode } from 'react'
import { Button } from '../ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle, DialogTrigger } from '../ui/dialog'

interface ConfirmDialogProps {
  title: string
  body: ReactNode
  confirmLabel: string
  // The label of the button that closes without confirming.
  cancelLabel?: string
  destructive?: boolean
  // Called on confirm; while a promise it returns is pending the buttons
  // wait, and if it rejects its message is shown and the dialog stays.
  onConfirm: () => void | Promise<unknown>
  // Either a trigger element that opens the dialog, or open and
  // onOpenChange to control it.
  trigger?: ReactNode
  open?: boolean
  onOpenChange?: (open: boolean) => void
}

// ConfirmDialog asks before something is done that cannot be undone.
export function ConfirmDialog({ title, body, confirmLabel, cancelLabel = 'Cancel', destructive, onConfirm, trigger, open, onOpenChange }: ConfirmDialogProps) {
  const [ownOpen, setOwnOpen] = useState(false)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const isOpen = open ?? ownOpen

  // A closed dialog forgets its error, however it was closed.
  useEffect(() => {
    if (!isOpen) setError('')
  }, [isOpen])

  const setOpen = (o: boolean) => {
    if (busy) return
    setOwnOpen(o)
    onOpenChange?.(o)
  }

  const confirm = async () => {
    setBusy(true)
    setError('')
    try {
      await onConfirm()
      setBusy(false)
      setOwnOpen(false)
      onOpenChange?.(false)
    } catch (e) {
      setBusy(false)
      setError(e instanceof Error ? e.message : String(e))
    }
  }

  return (
    <Dialog open={isOpen} onOpenChange={setOpen}>
      {trigger && <DialogTrigger asChild>{trigger}</DialogTrigger>}
      <DialogContent>
        <DialogHeader>
          <DialogTitle>{title}</DialogTitle>
          <DialogDescription asChild>
            <div>{body}</div>
          </DialogDescription>
        </DialogHeader>
        {error && (
          <p role="alert" className="whitespace-pre-wrap break-words text-xs text-destructive">
            {error}
          </p>
        )}
        <DialogFooter>
          <Button variant="outline" disabled={busy} onClick={() => setOpen(false)}>
            {cancelLabel}
          </Button>
          <Button variant={destructive ? 'destructive' : 'default'} disabled={busy} onClick={() => void confirm()}>
            {confirmLabel}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}
