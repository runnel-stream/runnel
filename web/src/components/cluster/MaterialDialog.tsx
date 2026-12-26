// MaterialDialog writes a Credential's material: the key file, the keys or
// the static values its source takes. Material is write-only: never
// prefilled, never shown again, never in a toast or an error line, and
// dropped with the form when the dialog closes.
import { Plus, X } from 'lucide-react'
import { useEffect, useId, useState, type FormEvent } from 'react'
import { materialKeys } from '../../lib/credentials'
import { secretKeyProblem } from '../../lib/names'
import { usePutCredentialMaterial } from '../../lib/queries'
import type { CredentialSource } from '../../lib/types'
import { textareaClass } from '../editor/panelFields'
import { Button } from '../ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog'
import { Input } from '../ui/input'
import { Label } from '../ui/label'
import { useToast } from '../ui/toast'

export interface MaterialTarget {
  name: string
  source: CredentialSource['type']
}

interface MaterialDialogProps {
  // The Credential whose material is written; null while closed.
  target: MaterialTarget | null
  onClose: () => void
}

export function MaterialDialog({ target, onClose }: MaterialDialogProps) {
  const [saving, setSaving] = useState(false)
  return (
    <Dialog open={target !== null} onOpenChange={(o) => !o && !saving && onClose()}>
      <DialogContent className="max-w-lg">
        {/* The form lives only while the dialog is open: closing it drops
            every value typed. */}
        {target && <MaterialForm key={target.name} target={target} onPendingChange={setSaving} onDone={onClose} />}
      </DialogContent>
    </Dialog>
  )
}

interface KeyRow {
  id: number
  key: string
  value: string
}

interface MaterialFormProps {
  target: MaterialTarget
  onPendingChange: (pending: boolean) => void
  onDone: () => void
}

const keyFileLabel = 'Service-account key file (key.json)'

function MaterialForm({ target, onPendingChange, onDone }: MaterialFormProps) {
  const { name, source } = target
  const { keys, optional } = materialKeys(source)
  const [keyFile, setKeyFile] = useState('')
  const [accessKeyId, setAccessKeyId] = useState('')
  const [secretAccessKey, setSecretAccessKey] = useState('')
  const [rows, setRows] = useState<KeyRow[]>([{ id: 0, key: '', value: '' }])
  const [nextId, setNextId] = useState(1)
  const [problem, setProblem] = useState('')
  const put = usePutCredentialMaterial()
  const { toast } = useToast()
  const ids = useId()

  useEffect(() => {
    onPendingChange(put.isPending)
    return () => onPendingChange(false)
  }, [put.isPending, onPendingChange])

  const setRow = (id: number, field: 'key' | 'value', v: string) => setRows((rs) => rs.map((r) => (r.id === id ? { ...r, [field]: v } : r)))

  // values is the material to send, or a problem saying why not.
  const values = (): Record<string, string> | string => {
    if (keys === 'any') {
      const out: Record<string, string> = {}
      for (const [i, r] of rows.entries()) {
        const k = r.key.trim()
        if (!k) {
          if (r.value) return `Row ${i + 1} has a value but no key.`
          continue
        }
        const keyIssue = secretKeyProblem(k)
        if (keyIssue) return `Key ${k}: ${keyIssue}`
        if (Object.hasOwn(out, k)) return `Key ${k} appears twice.`
        out[k] = r.value
      }
      return Object.keys(out).length === 0 ? 'Add at least one key.' : out
    }
    if (keys.includes('key.json')) {
      if (!keyFile.trim()) return optional ? {} : 'Paste the service-account key file.'
      return { 'key.json': keyFile }
    }
    if (!accessKeyId || !secretAccessKey) return 'Both the access key ID and the secret access key are needed.'
    return { accessKeyId, secretAccessKey }
  }

  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (put.isPending) return
    const v = values()
    if (typeof v === 'string') {
      setProblem(v)
      return
    }
    setProblem('')
    put.mutate(
      { name, values: v },
      {
        onSuccess: () => {
          onDone()
          toast({ title: `Material of ${name} written.`, description: 'It is never shown again.' })
        },
      },
    )
  }

  const password = (label: string, value: string, set: (v: string) => void) => {
    const id = `${ids}-${label.replace(/\W+/g, '-')}`
    return (
      <div className="grid gap-1.5">
        <Label htmlFor={id}>{label}</Label>
        <Input
          id={id}
          type="password"
          autoComplete="new-password"
          spellCheck={false}
          value={value}
          onChange={(e) => set(e.target.value)}
          className="font-mono"
        />
      </div>
    )
  }

  return (
    <form onSubmit={submit} autoComplete="off" className="grid gap-4">
      <DialogHeader>
        <DialogTitle>Material of {name}</DialogTitle>
        <DialogDescription>
          Source <span className="font-mono">{source}</span>.
        </DialogDescription>
      </DialogHeader>
      {keys === 'any' ? (
        <fieldset className="grid gap-2">
          <legend className="mb-1.5 text-sm font-medium">Values</legend>
          {rows.map((r, i) => (
            <div key={r.id} className="flex items-center gap-2">
              <Input
                aria-label={`Key ${i + 1}`}
                placeholder="key"
                value={r.key}
                onChange={(e) => setRow(r.id, 'key', e.target.value)}
                autoComplete="off"
                spellCheck={false}
                className="w-44 font-mono"
              />
              <Input
                aria-label={`Value ${i + 1}`}
                placeholder="value"
                type="password"
                autoComplete="new-password"
                spellCheck={false}
                value={r.value}
                onChange={(e) => setRow(r.id, 'value', e.target.value)}
                className="flex-1 font-mono"
              />
              <Button variant="ghost" size="icon" aria-label={`Remove key ${i + 1}`} disabled={rows.length === 1} onClick={() => setRows((rs) => rs.filter((x) => x.id !== r.id))}>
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
      ) : keys.includes('key.json') ? (
        <div className="grid gap-1.5">
          <Label htmlFor={`${ids}-key`}>{keyFileLabel}</Label>
          <textarea
            id={`${ids}-key`}
            value={keyFile}
            onChange={(e) => setKeyFile(e.target.value)}
            autoComplete="off"
            spellCheck={false}
            rows={6}
            className={textareaClass}
            aria-describedby={optional ? `${ids}-key-h` : undefined}
          />
          {optional && (
            <p id={`${ids}-key-h`} className="text-[11px] text-muted-foreground">
              Leave empty to use the broker's own identity.
            </p>
          )}
        </div>
      ) : (
        <div className="grid gap-3">
          {password('Access key ID', accessKeyId, setAccessKeyId)}
          {password('Secret access key', secretAccessKey, setSecretAccessKey)}
        </div>
      )}
      <p className="text-xs text-muted-foreground">Writing material replaces all of it. It is never shown again.</p>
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
